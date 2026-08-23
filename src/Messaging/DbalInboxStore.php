<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL\Messaging;

use Contempt\Messaging\Delivery\ConsumerId;
use Contempt\Messaging\Delivery\InboxStore;
use Contempt\Messaging\Envelope\MessageId;
use Doctrine\DBAL\Connection;
use Doctrine\DBAL\Platforms\AbstractMySQLPlatform;
use Doctrine\DBAL\Platforms\PostgreSQLPlatform;
use Doctrine\DBAL\Platforms\SQLitePlatform;
use Doctrine\DBAL\Types\Types;

final readonly class DbalInboxStore implements InboxStore
{
    public function __construct(private Connection $connection) {}

    #[\Override]
    public function acquire(
        MessageId $id,
        ConsumerId $consumer,
        \DateTimeImmutable $processedAt,
    ): bool {
        if (!$this->connection->isTransactionActive()) {
            throw new \LogicException('Inbox acquisition must enlist in the handler application transaction.');
        }

        $sql = match (true) {
            $this->connection->getDatabasePlatform() instanceof SQLitePlatform =>
                'INSERT OR IGNORE INTO contempt_inbox (message_id, consumer_id, processed_at) VALUES (?, ?, ?)',
            $this->connection->getDatabasePlatform() instanceof PostgreSQLPlatform =>
                'INSERT INTO contempt_inbox (message_id, consumer_id, processed_at) VALUES (?, ?, ?) ON CONFLICT (message_id, consumer_id) DO NOTHING',
            $this->connection->getDatabasePlatform() instanceof AbstractMySQLPlatform =>
                'INSERT IGNORE INTO contempt_inbox (message_id, consumer_id, processed_at) VALUES (?, ?, ?)',
            default => throw new UnsupportedInboxPlatform(\sprintf(
                'Atomic inbox acquisition is not implemented for Doctrine platform %s.',
                $this->connection->getDatabasePlatform()::class,
            )),
        };
        $affected = $this->connection->executeStatement(
            $sql,
            [
                (string) $id,
                (string) $consumer,
                $processedAt->setTimezone(new \DateTimeZone('UTC')),
            ],
            [Types::GUID, Types::STRING, Types::DATETIME_IMMUTABLE],
        );

        return (int) $affected === 1;
    }
}
