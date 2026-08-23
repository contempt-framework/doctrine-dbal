<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL\Messaging;

use Doctrine\DBAL\Schema\Schema;
use Doctrine\DBAL\Types\Types;

final class MessagingSchema
{
    public static function definition(): Schema
    {
        $schema = new Schema();
        $outbox = $schema->createTable('contempt_outbox');
        $outbox->addColumn('message_id', Types::GUID);
        $outbox->addColumn('destination', Types::STRING, ['length' => 128]);
        $outbox->addColumn('message_type', Types::STRING, ['length' => 255]);
        $outbox->addColumn('payload', Types::TEXT);
        $outbox->addColumn('headers', Types::JSON);
        $outbox->addColumn('attempt', Types::INTEGER);
        $outbox->addColumn('status', Types::STRING, ['length' => 16]);
        $outbox->addColumn('available_at', Types::DATETIME_IMMUTABLE);
        $outbox->addColumn('created_at', Types::DATETIME_IMMUTABLE);
        $outbox->addColumn('claimed_by', Types::STRING, ['length' => 128, 'notnull' => false]);
        $outbox->addColumn('claim_token', Types::GUID, ['notnull' => false]);
        $outbox->addColumn('claimed_until', Types::DATETIME_IMMUTABLE, ['notnull' => false]);
        $outbox->addColumn('published_at', Types::DATETIME_IMMUTABLE, ['notnull' => false]);
        $outbox->addColumn('failure_type', Types::STRING, ['length' => 255, 'notnull' => false]);
        $outbox->addColumn('failure_message', Types::STRING, ['length' => 1024, 'notnull' => false]);
        $outbox->addColumn('failed_at', Types::DATETIME_IMMUTABLE, ['notnull' => false]);
        $outbox->setPrimaryKey(['message_id']);
        $outbox->addIndex(['status', 'available_at', 'claimed_until'], 'contempt_outbox_claim_idx');

        $inbox = $schema->createTable('contempt_inbox');
        $inbox->addColumn('message_id', Types::GUID);
        $inbox->addColumn('consumer_id', Types::STRING, ['length' => 128]);
        $inbox->addColumn('processed_at', Types::DATETIME_IMMUTABLE);
        $inbox->setPrimaryKey(['message_id', 'consumer_id']);

        return $schema;
    }
}
