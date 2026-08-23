<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL\EventSourcing;

use Contempt\EventSourcing\Snapshot\AggregateSnapshot;
use Contempt\EventSourcing\Snapshot\AggregateSnapshotState;
use Contempt\EventSourcing\Snapshot\SnapshotStateTypeRegistry;
use Contempt\EventSourcing\Snapshot\SnapshotStore;
use Contempt\EventSourcing\Store\StreamId;
use Contempt\Serializer\SerializationFormat;
use Contempt\Serializer\Serializer;
use Doctrine\DBAL\Connection;
use Doctrine\DBAL\Exception\UniqueConstraintViolationException;
use Doctrine\DBAL\Types\Types;

final readonly class DbalSnapshotStore implements SnapshotStore
{
    public function __construct(
        private Connection $connection,
        private Serializer $serializer,
        private SnapshotStateTypeRegistry $types,
    ) {}

    public function load(StreamId $stream): ?AggregateSnapshot
    {
        $row = $this->connection->fetchAssociative(
            'SELECT version, state_type, payload, recorded_at FROM contempt_event_snapshots
             WHERE aggregate_type = ? AND aggregate_id = ?',
            [$stream->aggregateType, $stream->aggregateId],
            [Types::STRING, Types::STRING],
        );

        if ($row === false) {
            return null;
        }

        foreach (['version', 'state_type', 'payload', 'recorded_at'] as $column) {
            if (!\array_key_exists($column, $row)) {
                throw new \UnexpectedValueException(\sprintf('Snapshot row is missing column %s.', $column));
            }
        }

        if (!\is_string($row['state_type']) || !\is_string($row['payload']) || !\is_string($row['recorded_at'])) {
            throw new \UnexpectedValueException('Snapshot row contains invalid scalar columns.');
        }

        try {
            $recordedAt = new \DateTimeImmutable($row['recorded_at'], new \DateTimeZone('UTC'));
        } catch (\Exception $failure) {
            throw new \UnexpectedValueException('Snapshot recorded_at column is invalid.', 0, $failure);
        }

        $class = $this->types->classFor($row['state_type']);
        $state = $this->serializer->deserialize($row['payload'], $class, SerializationFormat::Json);

        if (!$state instanceof AggregateSnapshotState) {
            throw new \UnexpectedValueException('Deserialized snapshot state does not implement AggregateSnapshotState.');
        }

        return new AggregateSnapshot(
            $stream,
            self::storedVersion($row['version']),
            $state,
            $recordedAt->setTimezone(new \DateTimeZone('UTC')),
        );
    }

    public function save(AggregateSnapshot $snapshot): void
    {
        $values = [
            'aggregate_type' => $snapshot->stream->aggregateType,
            'aggregate_id' => $snapshot->stream->aggregateId,
            'version' => $snapshot->version,
            'state_type' => $this->types->typeFor($snapshot->state::class),
            'payload' => $this->serializer->serialize($snapshot->state, SerializationFormat::Json),
            'recorded_at' => $snapshot->recordedAt,
        ];
        $columnTypes = [
            'aggregate_type' => Types::STRING,
            'aggregate_id' => Types::STRING,
            'version' => Types::BIGINT,
            'state_type' => Types::STRING,
            'payload' => Types::TEXT,
            'recorded_at' => Types::DATETIME_IMMUTABLE,
        ];

        try {
            $this->connection->insert('contempt_event_snapshots', $values, $columnTypes);

            return;
        } catch (UniqueConstraintViolationException) {
        }

        $affected = $this->connection->executeStatement(
            'UPDATE contempt_event_snapshots
             SET version = ?, state_type = ?, payload = ?, recorded_at = ?
             WHERE aggregate_type = ? AND aggregate_id = ? AND version < ?',
            [
                $snapshot->version,
                $values['state_type'],
                $values['payload'],
                $snapshot->recordedAt,
                $snapshot->stream->aggregateType,
                $snapshot->stream->aggregateId,
                $snapshot->version,
            ],
            [
                Types::BIGINT,
                Types::STRING,
                Types::TEXT,
                Types::DATETIME_IMMUTABLE,
                Types::STRING,
                Types::STRING,
                Types::BIGINT,
            ],
        );

        if ($affected !== 1) {
            throw new \InvalidArgumentException('A snapshot store accepts only a newer aggregate version.');
        }
    }

    private static function storedVersion(mixed $value): int
    {
        if (!\is_int($value) && (!\is_string($value) || preg_match('/^[1-9][0-9]*$/D', $value) !== 1)) {
            throw new \UnexpectedValueException('Stored snapshot version must be a positive integer.');
        }

        $version = (int) $value;

        if ($version < 1) {
            throw new \UnexpectedValueException('Stored snapshot version overflowed.');
        }

        return $version;
    }
}
