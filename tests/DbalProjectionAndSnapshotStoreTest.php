<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL\Tests;

use Contempt\Doctrine\DBAL\EventSourcing\DbalProjectionCheckpointStore;
use Contempt\Doctrine\DBAL\EventSourcing\DbalSnapshotStore;
use Contempt\Doctrine\DBAL\EventSourcing\EventStoreSchema;
use Contempt\EventSourcing\Snapshot\AggregateSnapshot;
use Contempt\EventSourcing\Snapshot\AggregateSnapshotState;
use Contempt\EventSourcing\Snapshot\SnapshotStateTypeRegistry;
use Contempt\EventSourcing\Store\StreamId;
use Contempt\Serializer\CompiledJsonSerializer;
use Contempt\Serializer\Exception\InvalidPayload;
use Contempt\Serializer\JsonCodec;
use Doctrine\DBAL\Connection;
use Doctrine\DBAL\DriverManager;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;

#[CoversClass(DbalProjectionCheckpointStore::class)]
#[CoversClass(DbalSnapshotStore::class)]
#[CoversClass(SnapshotStateTypeRegistry::class)]
final class DbalProjectionAndSnapshotStoreTest extends TestCase
{
    private Connection $connection;

    protected function setUp(): void
    {
        $this->connection = DriverManager::getConnection(['driver' => 'pdo_sqlite', 'memory' => true]);

        foreach (EventStoreSchema::definition()->toSql($this->connection->getDatabasePlatform()) as $sql) {
            $this->connection->executeStatement($sql);
        }
    }

    protected function tearDown(): void
    {
        $this->connection->close();
    }

    public function testProjectionCheckpointCompareAndSwapCannotLoseARace(): void
    {
        $first = new DbalProjectionCheckpointStore($this->connection);
        $second = new DbalProjectionCheckpointStore($this->connection);

        self::assertSame(0, $first->position('orders'));
        self::assertTrue($first->advance('orders', 0, 10));
        self::assertFalse($second->advance('orders', 0, 20));
        self::assertSame(10, $second->position('orders'));
        self::assertTrue($second->advance('orders', 10, 20));
        self::assertSame(20, $first->position('orders'));
    }

    public function testProjectionCheckpointRejectsInvalidNameAndNonMonotonicAdvance(): void
    {
        $store = new DbalProjectionCheckpointStore($this->connection);

        foreach ([
            static fn(): int => $store->position('../orders'),
            static fn(): bool => $store->advance('orders', -1, 1),
            static fn(): bool => $store->advance('orders', 2, 2),
        ] as $invalid) {
            try {
                $invalid();
                self::fail('Invalid checkpoint operation was accepted.');
            } catch (\InvalidArgumentException) {
            }
        }

        $this->addToAssertionCount(1);
    }

    public function testSnapshotRoundTripsThroughCompiledSerializerAndKeepsNewestVersion(): void
    {
        $store = $this->snapshots();
        $stream = new StreamId('account', 'one');
        $store->save(new AggregateSnapshot(
            $stream,
            5,
            new DbalSnapshotState(100),
            new \DateTimeImmutable('2026-08-23T10:00:00Z'),
        ));

        $loaded = $store->load($stream);

        self::assertNotNull($loaded);
        self::assertSame(5, $loaded->version);
        self::assertEquals(new DbalSnapshotState(100), $loaded->state);
        self::assertSame('UTC', $loaded->recordedAt->getTimezone()->getName());

        $this->expectException(\InvalidArgumentException::class);
        $this->expectExceptionMessage('newer');

        $store->save(new AggregateSnapshot(
            $stream,
            4,
            new DbalSnapshotState(1),
            new \DateTimeImmutable('2026-08-23T11:00:00Z'),
        ));
    }

    public function testCorruptedSnapshotPayloadFailsClosed(): void
    {
        $store = $this->snapshots();
        $stream = new StreamId('account', 'corrupt');
        $store->save(new AggregateSnapshot(
            $stream,
            1,
            new DbalSnapshotState(100),
            new \DateTimeImmutable('2026-08-23T10:00:00Z'),
        ));
        $this->connection->update('contempt_event_snapshots', ['payload' => '{"balance":"100"}'], [
            'aggregate_type' => 'account',
            'aggregate_id' => 'corrupt',
        ]);

        $this->expectException(InvalidPayload::class);

        $store->load($stream);
    }

    private function snapshots(): DbalSnapshotStore
    {
        return new DbalSnapshotStore(
            $this->connection,
            new CompiledJsonSerializer([new DbalSnapshotStateCodec()]),
            new SnapshotStateTypeRegistry([DbalSnapshotState::class => 'account.snapshot.v1']),
        );
    }
}

final readonly class DbalSnapshotState implements AggregateSnapshotState
{
    public function __construct(public int $balance) {}
}

final readonly class DbalSnapshotStateCodec implements JsonCodec
{
    public function className(): string
    {
        return DbalSnapshotState::class;
    }

    public function wireType(): string
    {
        return 'account.snapshot.v1';
    }

    public function encode(object $value): array
    {
        if (!$value instanceof DbalSnapshotState) {
            throw new \InvalidArgumentException('Unexpected snapshot state.');
        }

        return ['balance' => $value->balance];
    }

    public function decode(array $payload): object
    {
        if (array_keys($payload) !== ['balance'] || !\is_int($payload['balance'] ?? null)) {
            throw new InvalidPayload(DbalSnapshotState::class);
        }

        return new DbalSnapshotState($payload['balance']);
    }
}
