<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL\Tests;

use Contempt\Core\Time\Duration;
use Contempt\Database\ConnectionHealthStatus;
use Contempt\Database\ConnectionName;
use Contempt\Doctrine\DBAL\DoctrineConnection;
use Contempt\Doctrine\DBAL\DoctrineTransactionDriver;
use Doctrine\DBAL\DriverManager;
use PHPUnit\Framework\Attributes\CoversClass;
use PHPUnit\Framework\TestCase;

#[CoversClass(DoctrineConnection::class)]
final class DoctrineConnectionTest extends TestCase
{
    private string $database;

    protected function setUp(): void
    {
        $path = tempnam(sys_get_temp_dir(), 'contempt-dbal-');
        self::assertIsString($path);
        $this->database = $path;
    }

    protected function tearDown(): void
    {
        unlink($this->database);
    }

    public function testProbeConnectsTheRealDatabaseAndExposesOneTransactionDriver(): void
    {
        $connection = DriverManager::getConnection(['driver' => 'pdo_sqlite', 'path' => $this->database]);
        $adapter = new DoctrineConnection(new ConnectionName('primary'), $connection, Duration::seconds(1));

        self::assertFalse($connection->isConnected());
        $health = $adapter->probe();

        self::assertSame(ConnectionHealthStatus::Up, $health->status);
        self::assertTrue($connection->isConnected());
        self::assertSame($connection, $adapter->connection());
        self::assertInstanceOf(DoctrineTransactionDriver::class, $adapter->transactionDriver());
        self::assertSame($adapter->transactionDriver(), $adapter->transactionDriver());
    }

    public function testResetRollsBackForeignWorkAndClosesForLongRunningSafety(): void
    {
        $connection = DriverManager::getConnection(['driver' => 'pdo_sqlite', 'path' => $this->database]);
        $connection->executeStatement('CREATE TABLE records (id INTEGER PRIMARY KEY)');
        $adapter = new DoctrineConnection(new ConnectionName('primary'), $connection);
        $connection->beginTransaction();
        $connection->insert('records', ['id' => 1]);

        $adapter->reset();

        self::assertFalse($connection->isConnected());
        self::assertFalse($connection->isTransactionActive());
        self::assertSame(0, $connection->fetchOne('SELECT COUNT(*) FROM records'));
    }
}
