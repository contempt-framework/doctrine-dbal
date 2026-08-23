<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL;

use Contempt\Core\Time\Duration;
use Contempt\Database\ConnectionHealth;
use Contempt\Database\ConnectionHealthStatus;
use Contempt\Database\ConnectionName;
use Contempt\Database\DatabaseConnection;
use Contempt\Transaction\Driver\TransactionDriver;
use Doctrine\DBAL\Connection;

final readonly class DoctrineConnection implements DatabaseConnection
{
    private DoctrineTransactionDriver $transactions;

    private Duration $degradedAfter;

    public function __construct(
        private ConnectionName $connectionName,
        private Connection $doctrineConnection,
        ?Duration $degradedAfter = null,
    ) {
        $this->degradedAfter = $degradedAfter ?? Duration::milliseconds(500);
        $this->transactions = new DoctrineTransactionDriver($doctrineConnection);
    }

    public function name(): ConnectionName
    {
        return $this->connectionName;
    }

    public function connection(): Connection
    {
        return $this->doctrineConnection;
    }

    public function transactionDriver(): TransactionDriver
    {
        return $this->transactions;
    }

    public function probe(): ConnectionHealth
    {
        $startedAt = self::monotonicNanoseconds();

        try {
            $this->doctrineConnection->executeQuery('SELECT 1')->fetchOne();
            $latency = self::elapsed($startedAt);
            $degraded = $latency->compareTo($this->degradedAfter) > 0;

            return new ConnectionHealth(
                $degraded ? ConnectionHealthStatus::Degraded : ConnectionHealthStatus::Up,
                $latency,
                $degraded ? 'high_latency' : null,
            );
        } catch (\Throwable) {
            return new ConnectionHealth(
                ConnectionHealthStatus::Down,
                self::elapsed($startedAt),
                'connection_failed',
            );
        }
    }

    public function reset(): void
    {
        $failure = null;
        $remaining = $this->doctrineConnection->getTransactionNestingLevel();

        try {
            while ($remaining > 0 && $this->doctrineConnection->isTransactionActive()) {
                $this->doctrineConnection->rollBack();
                --$remaining;
            }
        } catch (\Throwable $error) {
            $failure = $error;
        } finally {
            $this->doctrineConnection->close();
        }

        if ($failure !== null) {
            throw $failure;
        }
    }

    private static function monotonicNanoseconds(): int
    {
        $now = hrtime(true);

        if (!\is_int($now)) {
            throw new \RuntimeException('The platform did not provide an integer monotonic timestamp.');
        }

        return $now;
    }

    private static function elapsed(int $startedAt): Duration
    {
        return Duration::milliseconds(intdiv(max(0, self::monotonicNanoseconds() - $startedAt), 1_000_000));
    }
}
