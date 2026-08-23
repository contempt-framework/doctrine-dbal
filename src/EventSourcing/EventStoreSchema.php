<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL\EventSourcing;

use Doctrine\DBAL\Schema\Schema;
use Doctrine\DBAL\Types\Types;

final class EventStoreSchema
{
    public static function definition(): Schema
    {
        $schema = new Schema();
        $streams = $schema->createTable('contempt_event_streams');
        $streams->addColumn('aggregate_type', Types::STRING, ['length' => 128]);
        $streams->addColumn('aggregate_id', Types::STRING, ['length' => 255]);
        $streams->addColumn('version', Types::BIGINT);
        $streams->setPrimaryKey(['aggregate_type', 'aggregate_id']);

        $events = $schema->createTable('contempt_events');
        $events->addColumn('global_position', Types::BIGINT, ['autoincrement' => true]);
        $events->addColumn('event_id', Types::GUID);
        $events->addColumn('aggregate_type', Types::STRING, ['length' => 128]);
        $events->addColumn('aggregate_id', Types::STRING, ['length' => 255]);
        $events->addColumn('stream_version', Types::BIGINT);
        $events->addColumn('event_type', Types::STRING, ['length' => 255]);
        $events->addColumn('payload', Types::TEXT);
        $events->addColumn('metadata', Types::JSON);
        $events->addColumn('recorded_at', Types::DATETIME_IMMUTABLE);
        $events->setPrimaryKey(['global_position']);
        $events->addUniqueIndex(['event_id'], 'contempt_events_id_uq');
        $events->addUniqueIndex(
            ['aggregate_type', 'aggregate_id', 'stream_version'],
            'contempt_events_stream_version_uq',
        );
        $events->addIndex(['aggregate_type', 'aggregate_id', 'stream_version'], 'contempt_events_stream_idx');

        $checkpoints = $schema->createTable('contempt_projection_checkpoints');
        $checkpoints->addColumn('projection', Types::STRING, ['length' => 128]);
        $checkpoints->addColumn('position', Types::BIGINT);
        $checkpoints->setPrimaryKey(['projection']);

        $snapshots = $schema->createTable('contempt_event_snapshots');
        $snapshots->addColumn('aggregate_type', Types::STRING, ['length' => 128]);
        $snapshots->addColumn('aggregate_id', Types::STRING, ['length' => 255]);
        $snapshots->addColumn('version', Types::BIGINT);
        $snapshots->addColumn('state_type', Types::STRING, ['length' => 255]);
        $snapshots->addColumn('payload', Types::TEXT);
        $snapshots->addColumn('recorded_at', Types::DATETIME_IMMUTABLE);
        $snapshots->setPrimaryKey(['aggregate_type', 'aggregate_id']);

        return $schema;
    }
}
