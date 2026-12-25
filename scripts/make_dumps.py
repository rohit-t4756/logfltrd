import os
import sys
import random
import argparse

from logfltrd import log_generator
from logfltrd.normaliser import process_log_entry
from logfltrd.paths import DATA_DIR
from logfltrd.utilities.writer import Writer

# | Config
DEFAULT_SEED = 7
# (filename, records, anomaly rate); filenames match train_model.py's BASELINE_FILE and VALIDATION_FILES
DUMPS = [
    ("train_baseline.bin", 50000, 0.0),
    ("val_mixed.bin", 20000, 0.07),
    ("val_realistic.bin", 20000, 0.02),
]


def write_dump(path, count, anomaly_rate, seed=DEFAULT_SEED):
    """
    description: Generate and normalise logs without a broker; Frame them into a .bin dump; Rename into place only when complete
    calls:
        log_generator.generate_log() - one serialised raw log
        process_log_entry() - the normaliser's own transform, so the dump matches logs.normalized
        Writer.write() - prepend the 4 size bytes
    args:
        path - str or Path, final dump location
        count - int, records to write
        anomaly_rate - float 0-1, probability that a log is an anomaly
        seed - int, seeds the template and value choices (timestamps and trace ids still vary)
    out: int, records written
    """
    random.seed(seed)
    previous_rate = log_generator.ANOMALY_PROBABILITY
    log_generator.ANOMALY_PROBABILITY = anomaly_rate

    # Write to .partial first; rename on completion so a crash never leaves a half-written file
    partial_path = f"{path}.partial"
    written = 0
    try:
        with open(partial_path, 'wb') as output_stream:
            writer = Writer(output_stream)
            # Optimisation: resolve lookups once, outside the loop
            write_record = writer.write
            generate_log = log_generator.generate_log
            for _ in range(count):
                normalised = process_log_entry(generate_log())
                # Precaution: generate_log() always decodes, but keep the normaliser's skip contract
                if normalised is None:
                    continue
                write_record(normalised)
                written += 1
            # Force data onto disk before renaming
            writer.flush()
            os.fsync(output_stream.fileno())
        os.replace(partial_path, path)
    finally:
        log_generator.ANOMALY_PROBABILITY = previous_rate
    return written


if __name__ == "__main__":
    """
    description: Build the training and validation dumps in ./data; Skip dumps that already exist unless --force
    calls: write_dump() - build one dump
    args: CLI arguments
    out: None
    """

    # | | | Initialise Argument parser and parse arguments
    parser = argparse.ArgumentParser(description="Build the .bin training and validation dumps in ./data without Kafka.")
    parser.add_argument('--seed', type=int, default=DEFAULT_SEED, help=f'Seed for template and value choices (default {DEFAULT_SEED})')
    parser.add_argument('--force', action='store_true', help='Overwrite dumps that already exist')
    args = parser.parse_args()

    os.makedirs(DATA_DIR, exist_ok=True)

    # | | | Operation
    for filename, count, anomaly_rate in DUMPS:
        path = DATA_DIR / filename
        if path.exists() and not args.force:
            print(f"{filename}: already exists; skipping (use --force to overwrite).", file=sys.stderr)
            continue
        written = write_dump(path, count, anomaly_rate, args.seed)
        print(f"{filename}: wrote {written} records (anomaly rate {anomaly_rate}).", file=sys.stderr)
