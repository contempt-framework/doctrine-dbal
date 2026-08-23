<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL\Tests;

use Contempt\Doctrine\DBAL\DoctrineTransactionDriver;
use Contempt\Doctrine\DBAL\Messaging\DbalInboxStore;
use Contempt\Doctrine\DBAL\Messaging\MessagingSchema;
use Contempt\Messaging\Delivery\ConsumerId;
use Contempt\Messaging\Envelope\MessageId;
use Contempt\Transaction\ManagedTransactionManager;
use Doctrine\DBAL\Connection;
use Doctrine\DBAL\DriverManager;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;

#[CoversClass(DbalInboxStore::class)]
final class DbalInboxStoreTest extends TestCase
{
    private Connection $connection;

    private ManagedTransactionManager $transactions;

    private DbalInboxStore $store;

    protected function setUp(): void
    {
        $this->connection = DriverManager::getConnection(['driver' => 'pdo_sqlite', 'memory' => true]);

        foreach (MessagingSchema::definition()->toSql($this->connection->getDatabasePlatform()) as $sql) {
            $this->connection->executeStatement($sql);
        }

        $this->transactions = new ManagedTransactionManager([
            'default' => new DoctrineTransactionDriver($this->connection),
        ]);
        $this->store = new DbalInboxStore($this->connection);
    }

    protected function tearDown(): void
    {
        $this->connection->close();
    }

    public function testAcquireIsAtomicPerMessageAndLogicalConsumer(): void
    {
        $id = MessageId::fromString('00000000-0000-7000-8000-000000000001');
        $time = new \DateTimeImmutable('2026-08-22T10:00:00Z');

        self::assertTrue($this->transactions->transactional(
            fn() => $this->store->acquire($id, new ConsumerId('billing'), $time),
        ));
        self::assertFalse($this->transactions->transactional(
            fn() => $this->store->acquire($id, new ConsumerId('billing'), $time),
        ));
        self::assertTrue($this->transactions->transactional(
            fn() => $this->store->acquire($id, new ConsumerId('analytics'), $time),
        ));
        self::assertSame(2, $this->connection->fetchOne('SELECT COUNT(*) FROM contempt_inbox'));
    }

    public function testHandlerRollbackRemovesReservationSoRedeliveryCanRun(): void
    {
        $id = MessageId::fromString('00000000-0000-7000-8000-000000000001');
        $consumer = new ConsumerId('billing');
        $time = new \DateTimeImmutable('2026-08-22T10:00:00Z');

        try {
            $this->transactions->transactional(function () use ($id, $consumer, $time): never {
                self::assertTrue($this->store->acquire($id, $consumer, $time));
                throw new \RuntimeException('handler failed');
            });
        } catch (\RuntimeException) {
        }

        self::assertTrue($this->transactions->transactional(
            fn() => $this->store->acquire($id, $consumer, $time),
        ));
    }

    public function testAcquireOutsideTransactionIsRejected(): void
    {
        $this->expectException(\LogicException::class);

        $this->store->acquire(
            MessageId::generate(),
            new ConsumerId('billing'),
            new \DateTimeImmutable('2026-08-22T10:00:00Z'),
        );
    }
}
