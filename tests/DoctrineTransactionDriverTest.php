<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL\Tests;

use Contempt\Contracts\Transaction\IsolationLevel;
use Contempt\Contracts\Transaction\NestedTransactionMode;
use Contempt\Contracts\Transaction\TransactionOptions;
use Contempt\Doctrine\DBAL\DoctrineTransactionDriver;
use Contempt\Doctrine\DBAL\Exception\ForeignTransactionActive;
use Contempt\Doctrine\DBAL\IsolationMapper;
use Contempt\Transaction\ManagedTransactionManager;
use Doctrine\DBAL\Connection;
use Doctrine\DBAL\DriverManager;
use Doctrine\DBAL\TransactionIsolationLevel;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;

#[CoversClass(DoctrineTransactionDriver::class)]
#[CoversClass(IsolationMapper::class)]
final class DoctrineTransactionDriverTest extends TestCase
{
    private Connection $connection;

    private ManagedTransactionManager $transactions;

    protected function setUp(): void
    {
        $this->connection = DriverManager::getConnection(['driver' => 'pdo_sqlite', 'memory' => true]);
        $this->connection->executeStatement('CREATE TABLE records (id INTEGER PRIMARY KEY, value TEXT NOT NULL)');
        $this->transactions = new ManagedTransactionManager([
            'default' => new DoctrineTransactionDriver($this->connection),
        ]);
    }

    protected function tearDown(): void
    {
        $this->connection->close();
    }

    public function testCommitAndRollbackReachTheActualDatabase(): void
    {
        $this->transactions->transactional(function (): void {
            $this->connection->insert('records', ['id' => 1, 'value' => 'committed']);
        });

        try {
            $this->transactions->transactional(function (): never {
                $this->connection->insert('records', ['id' => 2, 'value' => 'rolled-back']);
                throw new \RuntimeException('force rollback');
            });
        } catch (\RuntimeException) {
        }

        self::assertSame(['committed'], $this->connection->fetchFirstColumn('SELECT value FROM records ORDER BY id'));
        self::assertFalse($this->connection->isTransactionActive());
    }

    public function testSavepointRollbackKeepsOuterDatabaseWorkCommittable(): void
    {
        $this->transactions->transactional(function (): void {
            $this->connection->insert('records', ['id' => 1, 'value' => 'outer']);

            try {
                $this->transactions->transactional(
                    function (): never {
                        $this->connection->insert('records', ['id' => 2, 'value' => 'inner']);
                        throw new \DomainException('inner failed');
                    },
                    new TransactionOptions(nested: NestedTransactionMode::Savepoint),
                );
            } catch (\DomainException) {
            }

            $this->connection->insert('records', ['id' => 3, 'value' => 'outer-after']);
        });

        self::assertSame(
            ['outer', 'outer-after'],
            $this->connection->fetchFirstColumn('SELECT value FROM records ORDER BY id'),
        );
    }

    public function testDriverRefusesToTakeOwnershipOfForeignTransaction(): void
    {
        $this->connection->beginTransaction();

        try {
            $this->expectException(ForeignTransactionActive::class);
            $this->transactions->begin();
        } finally {
            $this->connection->rollBack();
        }
    }

    public function testRequestedIsolationIsRestoredAfterCommitAndRollback(): void
    {
        $default = $this->connection->getTransactionIsolation();

        foreach ([false, true] as $fail) {
            try {
                $this->transactions->transactional(
                    static function () use ($fail): void {
                        if ($fail) {
                            throw new \RuntimeException('rollback');
                        }
                    },
                    new TransactionOptions(isolation: IsolationLevel::ReadUncommitted),
                );
            } catch (\RuntimeException) {
            }

            self::assertSame($default, $this->connection->getTransactionIsolation());
        }
    }

    public function testFailedCommitCanStillBeRolledBackByTheTransactionManager(): void
    {
        $database = tempnam(sys_get_temp_dir(), 'contempt-commit-');
        self::assertIsString($database);
        $connection = DriverManager::getConnection(['driver' => 'pdo_sqlite', 'path' => $database]);
        $connection->executeStatement('PRAGMA foreign_keys = ON');
        $connection->executeStatement('CREATE TABLE parent_records (id INTEGER PRIMARY KEY)');
        $connection->executeStatement(
            'CREATE TABLE child_records ('
            . 'id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL, '
            . 'FOREIGN KEY(parent_id) REFERENCES parent_records(id) DEFERRABLE INITIALLY DEFERRED)',
        );
        $transactions = new ManagedTransactionManager(['default' => new DoctrineTransactionDriver($connection)]);

        try {
            try {
                $transactions->transactional(function () use ($connection): void {
                    $connection->insert('child_records', ['id' => 1, 'parent_id' => 999]);
                });
                self::fail('Commit failure must escape.');
            } catch (\Throwable $error) {
                self::assertStringContainsString('FOREIGN KEY', strtoupper($error->getMessage()));
            }

            self::assertFalse($connection->isTransactionActive());
            self::assertSame(0, $connection->fetchOne('SELECT COUNT(*) FROM child_records'));
        } finally {
            $connection->close();
            unlink($database);
        }
    }

    public function testEveryFrameworkIsolationHasAnExactDoctrineEquivalent(): void
    {
        self::assertSame([
            TransactionIsolationLevel::READ_UNCOMMITTED,
            TransactionIsolationLevel::READ_COMMITTED,
            TransactionIsolationLevel::REPEATABLE_READ,
            TransactionIsolationLevel::SERIALIZABLE,
        ], array_map(
            IsolationMapper::toDoctrine(...),
            IsolationLevel::cases(),
        ));
    }
}
