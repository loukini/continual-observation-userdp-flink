# DP Streaming Archive

This archive contains an Apache Flink + Kafka pipeline for streaming prepared datasets and running a user-level differentially private count job.

## Dataset Source

The current streaming dataset is based on MovieTweetings ratings data from the upstream project:

- MovieTweetings: https://github.com/sidooms/MovieTweetings/blob/master/latest/ratings.dat

## What It Does

- Starts a local Kafka and Flink stack with Docker Compose.
- Streams a prepared CSV dataset into Kafka with the producer.
- Consumes that topic with the DP job and writes release records to a CSV file.
- Uses `make` as the main entry point for the common workflow.

## Main Files

- `Makefile` - common commands for the stack, producer, and DP job.
- `docker-compose.yml` - local Kafka and Flink services.
- `data/` - prepared datasets.
- `src/main/java/` - producer and streaming job source code.

## MovieTweetings Workflow

Use the MovieTweetings stream dataset with `OFFSET=earliest` so the DP job reads the full topic from the beginning.

1. Clean the local stack and volumes.

```bash
make compose-clean
```

2. Start Kafka and Flink.

```bash
make compose-up
```

3. Stream the MovieTweetings dataset into Kafka.

```bash
make stream-producer STREAM_INPUT=data/movietweetings_stream
```

4. Start the DP job on the same dataset.

```bash
make stream-dp STREAM_INPUT=data/movietweetings_stream OFFSET=earliest
```

The DP job is a streaming process, so it stays running after it consumes the current topic. Stop it with `Ctrl-C` when you are done.

## Output

The DP job writes CSV release records under `output/dp-releases/` by default. You can change the destination with:

```bash
make stream-dp STREAM_INPUT=data/movietweetings_stream OFFSET=earliest OUTPUT_DIR=/your/output/path
```

Each run writes a CSV file with the release rows for the selected dataset, topic, and offset mode.

## Useful Options

- `STREAM_INPUT` - dataset path, for example `data/movietweetings_stream`
- `OFFSET` - Kafka start position, `earliest` or `latest`
- `OUTPUT_DIR` - release output directory
- `PRODUCTION_RATE` - producer pacing, default `-1` for no throttling
- `RELEASE_EVERY` - emit a release every N events, default `1`
- `EPSILON`, `BETA`, `THETA`, `INITIAL_TAU` - DP job parameters

## Shutdown

To clean Maven build artifacts:

```bash
make clean
```

To stop the stack without removing volumes:

```bash
make compose-down
```

To stop the stack and remove volumes:

```bash
make compose-clean
```

## Notes

- `make` prints the available targets and their defaults.
- The MovieTweetings workflow above is the tested path for this archive.
- If you want to inspect the generated release CSV, look in `output/dp-releases/` after the DP job starts writing records.
