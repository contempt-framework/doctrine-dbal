<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL;

use Contempt\Contracts\Transaction\TransactionOptions;
use Contempt\Doctrine\DBAL\Exception\ForeignTransactionActive;
use Contempt\Doctrine\DBAL\Exception\TransactionCleanupFailed;
use Contempt\Transaction\Driver\TransactionDriver;
use Doctrine\DBAL\Connection;
use Doctrine\DBAL\Exception;
use Doctrine\DBAL\TransactionIsolationLevel;

final class DoctrineTransactionDriver implements TransactionDriver
{
    private bool $ownedTransaction = false;

    private ?TransactionIsolationLevel $previousIsolation = null;

    private bool $commitFailureClosedConnection = false;

    public function __construct(private readonly Connection $connection) {}

    /**
     * @throws \Throwable
     * @throws Exception
     */
    #[\Override]
    public function begin(TransactionOptions $options): void
    {
        if ($this->ownedTransaction || $this->connection->isTransactionActive()) {
            throw new ForeignTransactionActive(
                'Doctrine connection already has a transaction not opened by this Contempt transaction driver.',
            );
        }

        $previous = $this->connection->getTransactionIsolation();
        $requested = $options->isolation === null ? $previous : IsolationMapper::toDoctrine($options->isolation);
        $changed = $requested !== $previous;

        try {
            if ($changed) {
                $this->connection->setTransactionIsolation($requested);
            }

            $this->connection->beginTransaction();
        } catch (\Throwable $primary) {
            if ($changed) {
                try {
                    $this->connection->setTransactionIsolation($previous);
                } catch (\Throwable $cleanup) {
                    throw new TransactionCleanupFailed($primary, $cleanup);
                }
            }

            throw $primary;
        }

        $this->previousIsolation = $previous;
        $this->commitFailureClosedConnection = false;
        $this->ownedTransaction = true;
    }

    #[\Override]
    public function commit(): void
    {
        $this->guardOwnedTransaction();

        try {
            $this->connection->commit();
        } catch (\Throwable $error) {
            // DBAL decrements its nesting level even when the native commit
            // fails. Closing the native connection is then the only portable
            // fail-closed rollback across PDO, mysqli and pgsql drivers.
            $this->connection->close();
            $this->previousIsolation = null;
            $this->commitFailureClosedConnection = true;

            throw $error;
        }

        $this->finish();
    }

    #[\Override]
    public function rollBack(): void
    {
        if (!$this->ownedTransaction) {
            throw new \LogicException('The Doctrine transaction driver does not own an active transaction.');
        }

        if ($this->commitFailureClosedConnection) {
            $this->finish();

            return;
        }

        $this->guardOwnedTransaction();
        $primary = null;

        try {
            $this->connection->rollBack();
        } catch (\Throwable $error) {
            $primary = $error;
        }

        try {
            $this->finish();
        } catch (\Throwable $cleanup) {
            if ($primary !== null) {
                throw new TransactionCleanupFailed($primary, $cleanup);
            }

            throw $cleanup;
        }

        if ($primary !== null) {
            throw $primary;
        }
    }

    /**
     * @throws Exception
     */
    #[\Override]
    public function supportsSavepoints(): bool
    {
        return $this->connection->getDatabasePlatform()->supportsSavepoints();
    }

    /**
     * @throws Exception
     */
    #[\Override]
    public function createSavepoint(string $name): void
    {
        $this->guardOwnedTransaction();
        $this->guardSavepointName($name);
        $this->connection->createSavepoint($name);
    }

    /**
     * @throws Exception
     */
    #[\Override]
    public function releaseSavepoint(string $name): void
    {
        $this->guardOwnedTransaction();
        $this->guardSavepointName($name);
        $this->connection->releaseSavepoint($name);
    }

    /**
     * @throws Exception
     */
    #[\Override]
    public function rollBackSavepoint(string $name): void
    {
        $this->guardOwnedTransaction();
        $this->guardSavepointName($name);
        $this->connection->rollbackSavepoint($name);
    }

    /**
     * @throws Exception
     */
    private function finish(): void
    {
        $this->ownedTransaction = false;
        $this->commitFailureClosedConnection = false;
        $previous = $this->previousIsolation;
        $this->previousIsolation = null;

        if ($previous !== null && $this->connection->getTransactionIsolation() !== $previous) {
            $this->connection->setTransactionIsolation($previous);
        }
    }

    private function guardOwnedTransaction(): void
    {
        if (!$this->ownedTransaction || !$this->connection->isTransactionActive()) {
            throw new \LogicException('The Doctrine transaction driver does not own an active transaction.');
        }
    }

    private function guardSavepointName(string $name): void
    {
        if (preg_match('/^[A-Za-z][A-Za-z0-9_]{0,62}$/D', $name) !== 1) {
            throw new \InvalidArgumentException(\sprintf('Invalid savepoint name "%s".', $name));
        }
    }
}
