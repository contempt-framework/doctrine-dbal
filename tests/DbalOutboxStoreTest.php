<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL\Tests;

use Contempt\Core\Time\Duration;
use Contempt\Doctrine\DBAL\DoctrineTransactionDriver;
use Contempt\Doctrine\DBAL\Messaging\DbalOutboxStore;
use Contempt\Doctrine\DBAL\Messaging\MessagingSchema;
use Contempt\Doctrine\DBAL\Messaging\StaleOutboxLease;
use Contempt\Messaging\Delivery\DeliveryFailure;
use Contempt\Messaging\Delivery\Failure;
use Contempt\Messaging\Delivery\OutboxClaim;
use Contempt\Messaging\Delivery\OutboxMessage;
use Contempt\Messaging\Envelope\Envelope;
use Contempt\Messaging\Envelope\MessageHeaders;
use Contempt\Messaging\Envelope\MessageId;
use Contempt\Messaging\Envelope\MessageTypeRegistry;
use Contempt\Messaging\Retry\RetryDecision;
use Contempt\Messaging\Retry\RetryDisposition;
use Contempt\Messaging\Transport\OutboundEnvelope;
use Contempt\Serializer\CompiledJsonSerializer;
use Contempt\Serializer\Exception\InvalidPayload;
use Contempt\Serializer\JsonCodec;
use Contempt\Transaction\ManagedTransactionManager;
use Doctrine\DBAL\Connection;
use Doctrine\DBAL\DriverManager;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;
use Psr\Clock\ClockInterface;

#[CoversClass(DbalOutboxStore::class)]
#[CoversClass(MessagingSchema::class)]
final class DbalOutboxStoreTest extends TestCase
{
    private Connection $connection;

    private ManagedTransactionManager $transactions;

    private DbalOutboxStore $store;

    private MutableClock $clock;

    protected function setUp(): void
    {
        $this->connection = DriverManager::getConnection(['driver' => 'pdo_sqlite', 'memory' => true]);

        foreach (MessagingSchema::definition()->toSql($this->connection->getDatabasePlatform()) as $sql) {
            $this->connection->executeStatement($sql);
        }

        $this->clock = new MutableClock(new \DateTimeImmutable('2026-08-22T10:00:00Z'));
        $serializer = new CompiledJsonSerializer([new StoredEventCodec()]);
        $types = new MessageTypeRegistry([StoredEvent::class => 'orders.stored.v1']);
        $this->store = new DbalOutboxStore($this->connection, $serializer, $types, $this->clock);
        $this->transactions = new ManagedTransactionManager([
            'default' => new DoctrineTransactionDriver($this->connection),
        ]);
    }

    protected function tearDown(): void
    {
        $this->connection->close();
    }

    public function testStoreRefusesOperationsOutsideApplicationTransaction(): void
    {
        $this->expectException(\LogicException::class);
        $this->store->append($this->message());
    }

    public function testClaimIsExclusiveUntilLeaseExpiresAndPayloadRoundTrips(): void
    {
        $this->transactions->transactional(fn() => $this->store->append($this->message()));

        $first = $this->transactions->transactional(fn() => $this->store->claim($this->claim('worker-a', '10:00:00')));
        $contended = $this->transactions->transactional(fn() => $this->store->claim($this->claim('worker-b', '10:00:10')));
        $recovered = $this->transactions->transactional(fn() => $this->store->claim($this->claim('worker-b', '10:00:31')));

        self::assertCount(1, $first->messages);
        self::assertSame([], $contended->messages);
        self::assertCount(1, $recovered->messages);
        self::assertEquals(new StoredEvent(42), $recovered->messages[0]->outbound->envelope->message);
        self::assertSame('orders', $recovered->messages[0]->outbound->destination);
        self::assertNotSame($first->leaseId, $recovered->leaseId);

        $this->expectException(StaleOutboxLease::class);
        $this->transactions->transactional(
            fn() => $this->store->markPublished($first->messages[0]->id(), $first->leaseId),
        );
    }

    public function testRetryBecomesClaimableAtScheduledTimeAndIncrementsAttempt(): void
    {
        $this->transactions->transactional(fn() => $this->store->append($this->message()));
        $batch = $this->transactions->transactional(fn() => $this->store->claim($this->claim('worker-a', '10:00:00')));
        $failure = new DeliveryFailure(
            new Failure(\RuntimeException::class, 'broker unavailable'),
            new RetryDecision(RetryDisposition::Retry, 1, Duration::seconds(30)),
            new \DateTimeImmutable('2026-08-22T10:00:00Z'),
        );
        $claimedMessage = $this->onlyMessage($batch);
        $this->transactions->transactional(
            fn() => $this->store->markFailed($claimedMessage->id(), $batch->leaseId, $failure),
        );

        $early = $this->transactions->transactional(fn() => $this->store->claim($this->claim('worker-b', '10:00:29')));
        $ready = $this->transactions->transactional(fn() => $this->store->claim($this->claim('worker-b', '10:00:30')));

        self::assertSame([], $early->messages);
        self::assertSame(2, $this->onlyMessage($ready)->attempt);
    }

    public function testDeadLetterAndPublishedMessagesNeverReenterClaims(): void
    {
        foreach ([RetryDisposition::DeadLetter, null] as $outcome) {
            $message = $this->message(MessageId::generate());
            $this->transactions->transactional(fn() => $this->store->append($message));
            $batch = $this->transactions->transactional(fn() => $this->store->claim($this->claim('worker-a', '10:00:00')));

            $this->transactions->transactional(function () use ($batch, $outcome): void {
                $id = $this->onlyMessage($batch)->id();

                if ($outcome === null) {
                    $this->store->markPublished($id, $batch->leaseId);

                    return;
                }

                $this->store->markFailed(
                    $id,
                    $batch->leaseId,
                    new DeliveryFailure(
                        new Failure(\RuntimeException::class, 'poison'),
                        new RetryDecision($outcome, 3, Duration::zero()),
                        new \DateTimeImmutable('2026-08-22T10:00:00Z'),
                    ),
                );
            });
        }

        $later = $this->transactions->transactional(fn() => $this->store->claim($this->claim('worker-c', '11:00:00')));
        self::assertSame([], $later->messages);
    }

    private function message(?MessageId $id = null): OutboxMessage
    {
        $id ??= MessageId::fromString('00000000-0000-7000-8000-000000000001');

        return new OutboxMessage(
            new OutboundEnvelope(
                new Envelope($id, new StoredEvent(42), new MessageHeaders(['message_id' => (string) $id])),
                'orders',
            ),
            1,
        );
    }

    private function claim(string $worker, string $time): OutboxClaim
    {
        return new OutboxClaim(
            $worker,
            10,
            Duration::seconds(30),
            new \DateTimeImmutable('2026-08-22T' . $time . 'Z'),
        );
    }

    private function onlyMessage(\Contempt\Messaging\Delivery\OutboxBatch $batch): OutboxMessage
    {
        $messages = $batch->messages;
        $message = array_shift($messages);

        if ($message === null || $messages !== []) {
            self::fail('Expected exactly one claimed outbox message.');
        }

        return $message;
    }
}

final readonly class StoredEvent
{
    public function __construct(public int $orderId) {}
}

final readonly class StoredEventCodec implements JsonCodec
{
    public function className(): string
    {
        return StoredEvent::class;
    }

    public function wireType(): string
    {
        return 'orders.stored.v1';
    }

    public function encode(object $value): array
    {
        if (!$value instanceof StoredEvent) {
            throw new \LogicException('Invalid generated codec wiring.');
        }

        return ['orderId' => $value->orderId];
    }

    public function decode(array $payload): object
    {
        $orderId = $payload['orderId'] ?? null;

        if (!\is_int($orderId) || array_keys($payload) !== ['orderId']) {
            throw new InvalidPayload('Invalid stored event payload.');
        }

        return new StoredEvent($orderId);
    }
}

final class MutableClock implements ClockInterface
{
    public function __construct(private \DateTimeImmutable $time) {}

    public function now(): \DateTimeImmutable
    {
        return $this->time;
    }
}
