<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL\Tests;

use Contempt\Contracts\Messaging\DomainEvent;
use Contempt\Doctrine\DBAL\EventSourcing\DbalEventStore;
use Contempt\Doctrine\DBAL\EventSourcing\EventStoreSchema;
use Contempt\EventSourcing\Store\ConcurrencyConflict;
use Contempt\EventSourcing\Store\EventMetadata;
use Contempt\EventSourcing\Store\StoredEvent;
use Contempt\EventSourcing\Store\StreamId;
use Contempt\EventSourcing\Upcasting\EventUpcaster;
use Contempt\EventSourcing\Upcasting\EventUpcasterChain;
use Contempt\Messaging\Envelope\MessageTypeRegistry;
use Contempt\Serializer\CompiledJsonSerializer;
use Contempt\Serializer\Exception\InvalidPayload;
use Contempt\Serializer\JsonCodec;
use Contempt\Serializer\SerializationFormat;
use Contempt\Serializer\Serializer;
use Doctrine\DBAL\Connection;
use Doctrine\DBAL\DriverManager;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Psr\Clock\ClockInterface;

#[CoversClass(DbalEventStore::class)]
#[CoversClass(EventStoreSchema::class)]
final class DbalEventStoreTest extends TestCase
{
    private Connection $connection;
    private DbalEventStore $store;

    protected function setUp(): void
    {
        $this->connection = DriverManager::getConnection(['driver' => 'pdo_sqlite', 'memory' => true]);

        foreach (EventStoreSchema::definition()->toSql($this->connection->getDatabasePlatform()) as $sql) {
            $this->connection->executeStatement($sql);
        }

        $serializer = new CompiledJsonSerializer([new DbalStoredEventCodec()]);
        $this->store = new DbalEventStore(
            $this->connection,
            $serializer,
            new MessageTypeRegistry([DbalStoredEvent::class => 'orders.stored.v1']),
            new DbalEventClock(new \DateTimeImmutable('2026-08-23T12:00:00Z')),
        );
    }

    protected function tearDown(): void
    {
        $this->connection->close();
    }

    public function testAppendRoundTripsStreamMetadataAndGlobalFeed(): void
    {
        $first = new StreamId('order', 'a');
        $second = new StreamId('order', 'b');
        $this->store->append($first, 0, [new DbalStoredEvent(1), new DbalStoredEvent(2)], new EventMetadata(['tenant' => 'acme']));
        $this->store->append($second, 0, [new DbalStoredEvent(3)]);

        $loaded = $this->store->load($first, 1);
        self::assertCount(1, $loaded);
        self::assertEquals(new DbalStoredEvent(2), $loaded[0]->event);
        self::assertSame(['tenant' => 'acme'], $loaded[0]->metadata->all());
        self::assertSame('UTC', $loaded[0]->recordedAt->getTimezone()->getName());

        $global = $this->store->loadFromGlobalPosition(1, 2);
        self::assertSame([2, 3], array_map(static fn(StoredEvent $event): int => $event->globalPosition, $global));
        self::assertSame([2, 3], array_map(
            static fn(StoredEvent $event): int => $event->event instanceof DbalStoredEvent ? $event->event->number : 0,
            $global,
        ));
    }

    public function testStaleExpectedVersionDoesNotAppendPartialEvents(): void
    {
        $stream = new StreamId('order', 'a');
        $this->store->append($stream, 0, [new DbalStoredEvent(1)]);

        try {
            $this->store->append($stream, 0, [new DbalStoredEvent(2), new DbalStoredEvent(3)]);
            self::fail('Stale append was accepted.');
        } catch (ConcurrencyConflict $failure) {
            self::assertSame(0, $failure->expectedVersion);
            self::assertSame(1, $failure->actualVersion);
        }

        self::assertCount(1, $this->store->load($stream));
    }

    public function testSerializationFailureRollsBackReservedStreamVersionAndWholeBatch(): void
    {
        $store = new DbalEventStore(
            $this->connection,
            new FailingEventSerializer(),
            new MessageTypeRegistry([DbalStoredEvent::class => 'orders.stored.v1']),
            new DbalEventClock(new \DateTimeImmutable('2026-08-23T12:00:00Z')),
        );
        $stream = new StreamId('order', 'rollback');

        try {
            $store->append($stream, 0, [new DbalStoredEvent(1), new DbalStoredEvent(2)]);
            self::fail('Serialization failure was swallowed.');
        } catch (\RuntimeException $failure) {
            self::assertSame('serialization failed', $failure->getMessage());
        }

        self::assertSame(0, $this->connection->fetchOne('SELECT COUNT(*) FROM contempt_event_streams'));
        self::assertSame(0, $this->connection->fetchOne('SELECT COUNT(*) FROM contempt_events'));
        self::assertSame([], $store->append($stream, 0, []));
    }

    public function testLegacyStoredPayloadIsUpcastBeforeCurrentDeserializerRuns(): void
    {
        $stream = new StreamId('order', 'legacy');
        $this->store->append($stream, 0, [new DbalStoredEvent(1)]);
        $this->connection->executeStatement(
            'UPDATE contempt_events SET event_type = ?, payload = ?',
            ['orders.stored.v1', '{"legacy_number":"41"}'],
        );
        $store = new DbalEventStore(
            $this->connection,
            new CompiledJsonSerializer([new DbalStoredEventCodec()]),
            new MessageTypeRegistry([DbalStoredEvent::class => 'orders.stored.v2']),
            new DbalEventClock(new \DateTimeImmutable('2026-08-23T12:00:00Z')),
            new EventUpcasterChain([new LegacyDbalStoredEventUpcaster()]),
        );

        $loaded = $store->load($stream);

        self::assertCount(1, $loaded);
        self::assertEquals(new DbalStoredEvent(42), $loaded[0]->event);
    }

    public function testMalformedLegacyPayloadFailsClosedBeforeUpcasterExecution(): void
    {
        $stream = new StreamId('order', 'corrupt');
        $this->store->append($stream, 0, [new DbalStoredEvent(1)]);
        $this->connection->executeStatement(
            'UPDATE contempt_events SET event_type = ?, payload = ?',
            ['orders.stored.v1', '["not-an-object"]'],
        );
        $store = new DbalEventStore(
            $this->connection,
            new CompiledJsonSerializer([new DbalStoredEventCodec()]),
            new MessageTypeRegistry([DbalStoredEvent::class => 'orders.stored.v2']),
            new DbalEventClock(new \DateTimeImmutable('2026-08-23T12:00:00Z')),
            new EventUpcasterChain([new LegacyDbalStoredEventUpcaster()]),
        );

        $this->expectException(\UnexpectedValueException::class);
        $this->expectExceptionMessage('JSON object');

        $store->load($stream);
    }
}

final readonly class DbalStoredEvent implements DomainEvent
{
    public function __construct(public int $number) {}
}

final readonly class DbalStoredEventCodec implements JsonCodec
{
    public function className(): string
    {
        return DbalStoredEvent::class;
    }

    public function wireType(): string
    {
        return 'orders.stored.v2';
    }

    public function encode(object $value): array
    {
        if (!$value instanceof DbalStoredEvent) {
            throw new \InvalidArgumentException('Unexpected event.');
        }

        return ['number' => $value->number];
    }

    public function decode(array $payload): object
    {
        if (array_keys($payload) !== ['number'] || !\is_int($payload['number'] ?? null)) {
            throw new InvalidPayload(DbalStoredEvent::class);
        }

        return new DbalStoredEvent($payload['number']);
    }
}

final readonly class LegacyDbalStoredEventUpcaster implements EventUpcaster
{
    public function sourceType(): string
    {
        return 'orders.stored.v1';
    }

    public function targetType(): string
    {
        return 'orders.stored.v2';
    }

    public function upcast(array $payload): array
    {
        $legacy = $payload['legacy_number'] ?? null;

        if (!\is_string($legacy) || preg_match('/^[0-9]+$/D', $legacy) !== 1) {
            throw new \UnexpectedValueException('Legacy event number is invalid.');
        }

        return ['number' => (int) $legacy + 1];
    }
}

final readonly class DbalEventClock implements ClockInterface
{
    public function __construct(private \DateTimeImmutable $time) {}

    public function now(): \DateTimeImmutable
    {
        return $this->time;
    }
}

final class FailingEventSerializer implements Serializer
{
    private int $calls = 0;

    public function serialize(object $value, SerializationFormat $format): string
    {
        if (++$this->calls % 2 === 0) {
            throw new \RuntimeException('serialization failed');
        }

        return '{"number":1}';
    }

    public function deserialize(string $payload, string $type, SerializationFormat $format): object
    {
        throw new \LogicException('Failing serializer is append-only.');
    }
}
