<?php

declare(strict_types=1);

namespace Contempt\Doctrine\DBAL\EventSourcing;

use Contempt\Contracts\Messaging\DomainEvent;
use Contempt\Core\Identity\Uuid;
use Contempt\EventSourcing\Store\ConcurrencyConflict;
use Contempt\EventSourcing\Store\EventMetadata;
use Contempt\EventSourcing\Store\GlobalEventStore;
use Contempt\EventSourcing\Store\StoredEvent;
use Contempt\EventSourcing\Store\StreamId;
use Contempt\EventSourcing\Upcasting\EventUpcasterChain;
use Contempt\Messaging\Envelope\MessageTypeRegistry;
use Contempt\Serializer\SerializationFormat;
use Contempt\Serializer\Serializer;
use Doctrine\DBAL\Connection;
use Doctrine\DBAL\Exception\UniqueConstraintViolationException;
use Doctrine\DBAL\Types\Types;
use Psr\Clock\ClockInterface;

final readonly class DbalEventStore implements GlobalEventStore
{
    public function __construct(
        private Connection $connection,
        private Serializer $serializer,
        private MessageTypeRegistry $types,
        private ClockInterface $clock,
        private EventUpcasterChain $upcasters = new EventUpcasterChain(),
    ) {}

    public function load(StreamId $stream, int $afterVersion = 0): array
    {
        if ($afterVersion < 0) {
            throw new \InvalidArgumentException('Event stream cursor must not be negative.');
        }

        $rows = $this->connection->fetchAllAssociative(
            'SELECT global_position, event_id, aggregate_type, aggregate_id, stream_version, event_type, payload, metadata, recorded_at
             FROM contempt_events
             WHERE aggregate_type = ? AND aggregate_id = ? AND stream_version > ?
             ORDER BY stream_version',
            [$stream->aggregateType, $stream->aggregateId, $afterVersion],
            [Types::STRING, Types::STRING, Types::BIGINT],
        );

        return array_map($this->hydrate(...), $rows);
    }

    public function append(
        StreamId $stream,
        int $expectedVersion,
        array $events,
        EventMetadata $metadata = new EventMetadata(),
    ): array {
        if ($expectedVersion < 0) {
            throw new \InvalidArgumentException('Expected stream version must not be negative.');
        }

        foreach ($events as $event) {
            if (!$event instanceof DomainEvent) {
                throw new \InvalidArgumentException('Event store accepts only domain events.');
            }
        }

        if (\count($events) > PHP_INT_MAX - $expectedVersion) {
            throw new \OverflowException('Event stream version overflow.');
        }

        if ($events === []) {
            $actual = $this->currentVersion($stream);

            if ($actual !== $expectedVersion) {
                throw new ConcurrencyConflict($expectedVersion, $actual);
            }

            return [];
        }

        $operation = fn(): array => $this->appendBatch($stream, $expectedVersion, $events, $metadata);

        return $this->connection->transactional($operation);
    }

    public function loadFromGlobalPosition(int $afterPosition, int $limit): array
    {
        if ($afterPosition < 0) {
            throw new \InvalidArgumentException('Global event cursor must not be negative.');
        }

        if ($limit < 1 || $limit > 10_000) {
            throw new \InvalidArgumentException('Global event batch size must be between 1 and 10,000.');
        }

        $rows = $this->connection->fetchAllAssociative(
            \sprintf(
                'SELECT global_position, event_id, aggregate_type, aggregate_id, stream_version, event_type, payload, metadata, recorded_at
                 FROM contempt_events WHERE global_position > ? ORDER BY global_position LIMIT %d',
                $limit,
            ),
            [$afterPosition],
            [Types::BIGINT],
        );

        return array_map($this->hydrate(...), $rows);
    }

    /**
     * @param list<DomainEvent> $events
     * @return list<StoredEvent>
     */
    private function appendBatch(
        StreamId $stream,
        int $expectedVersion,
        array $events,
        EventMetadata $metadata,
    ): array {
        $newVersion = $expectedVersion + \count($events);
        $this->reserveVersions($stream, $expectedVersion, $newVersion);
        $recordedAt = $this->clock->now()->setTimezone(new \DateTimeZone('UTC'));
        $stored = [];

        foreach ($events as $offset => $event) {
            $id = Uuid::v7($recordedAt);
            $version = $expectedVersion + $offset + 1;
            $type = $this->types->typeFor($event::class);
            $this->connection->insert('contempt_events', [
                'event_id' => $id->toString(),
                'aggregate_type' => $stream->aggregateType,
                'aggregate_id' => $stream->aggregateId,
                'stream_version' => $version,
                'event_type' => $type,
                'payload' => $this->serializer->serialize($event, SerializationFormat::Json),
                'metadata' => $metadata->all(),
                'recorded_at' => $recordedAt,
            ], [
                'event_id' => Types::GUID,
                'aggregate_type' => Types::STRING,
                'aggregate_id' => Types::STRING,
                'stream_version' => Types::BIGINT,
                'event_type' => Types::STRING,
                'payload' => Types::TEXT,
                'metadata' => Types::JSON,
                'recorded_at' => Types::DATETIME_IMMUTABLE,
            ]);
            $position = $this->connection->fetchOne(
                'SELECT global_position FROM contempt_events WHERE event_id = ?',
                [$id->toString()],
                [Types::GUID],
            );

            if (!\is_int($position) && (!\is_string($position) || preg_match('/^[1-9][0-9]*$/D', $position) !== 1)) {
                throw new \UnexpectedValueException('Database generated an invalid global event position.');
            }

            $stored[] = new StoredEvent($id, $stream, $version, (int) $position, $event, $metadata, $recordedAt);
        }

        return $stored;
    }

    private function reserveVersions(StreamId $stream, int $expectedVersion, int $newVersion): void
    {
        if ($expectedVersion === 0) {
            try {
                $this->connection->insert('contempt_event_streams', [
                    'aggregate_type' => $stream->aggregateType,
                    'aggregate_id' => $stream->aggregateId,
                    'version' => $newVersion,
                ], [
                    'aggregate_type' => Types::STRING,
                    'aggregate_id' => Types::STRING,
                    'version' => Types::BIGINT,
                ]);

                return;
            } catch (UniqueConstraintViolationException) {
                throw new ConcurrencyConflict(0, $this->currentVersion($stream));
            }
        }

        $affected = $this->connection->executeStatement(
            'UPDATE contempt_event_streams SET version = ? WHERE aggregate_type = ? AND aggregate_id = ? AND version = ?',
            [$newVersion, $stream->aggregateType, $stream->aggregateId, $expectedVersion],
            [Types::BIGINT, Types::STRING, Types::STRING, Types::BIGINT],
        );

        if ((int) $affected !== 1) {
            throw new ConcurrencyConflict($expectedVersion, $this->currentVersion($stream));
        }
    }

    private function currentVersion(StreamId $stream): int
    {
        $version = $this->connection->fetchOne(
            'SELECT version FROM contempt_event_streams WHERE aggregate_type = ? AND aggregate_id = ?',
            [$stream->aggregateType, $stream->aggregateId],
            [Types::STRING, Types::STRING],
        );

        if ($version === false) {
            return 0;
        }

        if (!\is_int($version) && (!\is_string($version) || preg_match('/^[0-9]+$/D', $version) !== 1)) {
            throw new \UnexpectedValueException('Event stream version column is invalid.');
        }

        return (int) $version;
    }

    /** @param array<string, mixed> $row */
    private function hydrate(array $row): StoredEvent
    {
        foreach (['global_position', 'event_id', 'aggregate_type', 'aggregate_id', 'stream_version', 'event_type', 'payload', 'metadata', 'recorded_at'] as $column) {
            if (!\array_key_exists($column, $row)) {
                throw new \UnexpectedValueException(\sprintf('Event row is missing column %s.', $column));
            }
        }

        if (
            !\is_string($row['event_id'])
            || !\is_string($row['aggregate_type'])
            || !\is_string($row['aggregate_id'])
            || !\is_string($row['event_type'])
            || !\is_string($row['payload'])
            || !\is_string($row['recorded_at'])
        ) {
            throw new \UnexpectedValueException('Event row contains invalid scalar columns.');
        }

        $position = self::positiveInteger($row['global_position'], 'global position');
        $version = self::positiveInteger($row['stream_version'], 'stream version');
        $metadata = \is_string($row['metadata'])
            ? json_decode($row['metadata'], true, 32, JSON_THROW_ON_ERROR)
            : $row['metadata'];

        if (!\is_array($metadata) || ($metadata !== [] && array_is_list($metadata))) {
            throw new \UnexpectedValueException('Event metadata column must contain a JSON object.');
        }

        $metadataValues = [];

        foreach ($metadata as $name => $value) {
            if (!\is_string($name)) {
                throw new \UnexpectedValueException('Event metadata names must be strings.');
            }

            $metadataValues[$name] = $value;
        }

        try {
            $recordedAt = new \DateTimeImmutable($row['recorded_at'], new \DateTimeZone('UTC'));
        } catch (\Exception $failure) {
            throw new \UnexpectedValueException('Event recorded_at column is invalid.', 0, $failure);
        }

        $serialized = $this->upcasters->upcast($row['event_type'], self::decodePayload($row['payload']));
        $class = $this->types->classFor($serialized->type);

        try {
            $payload = json_encode(
                $serialized->payload,
                JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE | JSON_PRESERVE_ZERO_FRACTION,
                64,
            );
        } catch (\JsonException $failure) {
            throw new \UnexpectedValueException('Upcast event payload cannot be encoded as JSON.', 0, $failure);
        }

        $event = $this->serializer->deserialize($payload, $class, SerializationFormat::Json);

        if (!$event instanceof DomainEvent) {
            throw new \UnexpectedValueException('Deserialized event does not implement DomainEvent.');
        }

        return new StoredEvent(
            Uuid::fromString($row['event_id']),
            new StreamId($row['aggregate_type'], $row['aggregate_id']),
            $version,
            $position,
            $event,
            new EventMetadata($metadataValues),
            $recordedAt->setTimezone(new \DateTimeZone('UTC')),
        );
    }

    private static function positiveInteger(mixed $value, string $column): int
    {
        if (!\is_int($value) && (!\is_string($value) || preg_match('/^[1-9][0-9]*$/D', $value) !== 1)) {
            throw new \UnexpectedValueException(\sprintf('Event %s column must be a positive integer.', $column));
        }

        $integer = (int) $value;

        if ($integer < 1) {
            throw new \UnexpectedValueException(\sprintf('Event %s column overflowed.', $column));
        }

        return $integer;
    }

    /** @return array<string, mixed> */
    private static function decodePayload(string $payload): array
    {
        if (\strlen($payload) > 1_048_576) {
            throw new \UnexpectedValueException('Stored event payload exceeds the 1,048,576-byte limit.');
        }

        try {
            $decoded = json_decode($payload, true, 64, JSON_THROW_ON_ERROR);
        } catch (\JsonException $failure) {
            throw new \UnexpectedValueException('Stored event payload contains malformed JSON.', 0, $failure);
        }

        if (!\is_array($decoded) || ($decoded !== [] && array_is_list($decoded))) {
            throw new \UnexpectedValueException('Stored event payload must be a JSON object.');
        }

        $object = [];

        foreach ($decoded as $name => $value) {
            if (!\is_string($name)) {
                throw new \UnexpectedValueException('Stored event property names must be strings.');
            }

            $object[$name] = $value;
        }

        return $object;
    }
}
