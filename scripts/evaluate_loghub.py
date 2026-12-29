import sys
import argparse
from multiprocessing import Pool
from itertools import batched

import numpy as np

from logfltrd.proto_schemas import log_pb2
from logfltrd.features import DEFAULT_MIN_LEVEL, FamiliarityModel, score_rows
from logfltrd.normaliser import normalise_message

# | Config
CHUNK_SIZE = 100_000
NORMAL_LABEL = "-"
# Anomalous lines with the same label this close together count as one incident
INCIDENT_GAP_SECONDS = 600
WARN, ERROR, FATAL = log_pb2.LOG_LEVEL_WARN, log_pb2.LOG_LEVEL_ERROR, log_pb2.LOG_LEVEL_FATAL
BGL_LEVELS = {"INFO": log_pb2.LOG_LEVEL_INFO, "WARNING": WARN, "SEVERE": ERROR, "ERROR": ERROR, "FATAL": FATAL, "FAILURE": FATAL}


# | Reading

def parse_bgl(line):
    """
    description: Read one BGL line: label, Unix time, date, node, time, node, type, component, level, message
    calls: normalise_message() - mask volatile values like the normaliser stage does
    args: line (str)
    out: ((normalised_message, level), label, Unix time)
    """
    parts = line.rstrip("\n").split(" ", 9)
    message = parts[9] if len(parts) > 9 else ""
    return (normalise_message(message), BGL_LEVELS.get(parts[8], log_pb2.LOG_LEVEL_INFO)), parts[0], int(parts[1])


def parse_thunderbird(line):
    """
    description: Read one Thunderbird line: label, Unix time, date, node, month, day, time, user@node, message; It has no level
    calls: normalise_message() - mask volatile values like the normaliser stage does
    args: line (str)
    out: ((normalised_message, level), label, Unix time)
    """
    parts = line.rstrip("\n").split(" ", 8)
    message = parts[8] if len(parts) > 8 else ""
    return (normalise_message(message), log_pb2.LOG_LEVEL_UNSPECIFIED), parts[0], int(parts[1])


PARSERS = {"bgl": parse_bgl, "thunderbird": parse_thunderbird}


def parse_chunk(job):
    parser, lines = job
    return [parser(line) for line in lines]


def load(dataset, path, max_lines=None):
    """
    description: Read a labelled log file, keeping each distinct message once to save memory
    calls: parse_bgl(), parse_thunderbird() - read one line
    args: dataset (str, key of PARSERS), path (str), max_lines (int, stop after this many usable lines)
    out: (rows, row number per line, label per line, Unix time per line)
    """
    ids, line_ids, labels, times = {}, [], [], []
    with open(path, encoding="utf-8", errors="replace") as log_file, Pool() as pool:
        # Precaution: a few lines are cut short and have no message
        lines = (line for line in log_file if line.count(" ") > 7)
        if max_lines:
            lines = (line for _, line in zip(range(max_lines), lines))
        for chunk in pool.imap(parse_chunk, ((PARSERS[dataset], chunk) for chunk in batched(lines, CHUNK_SIZE))):
            for row, label, time in chunk:
                line_ids.append(ids.setdefault(row, len(ids)))
                labels.append(label)
                times.append(time)
    rows = np.array(list(ids), dtype=object).reshape(-1, 2)
    return rows, np.array(line_ids), np.array(labels), np.array(times)


# | Training data

def training_rows(line_ids, labels, incidents, row_count):
    """
    description: Pick the rows to train on, and which of them to mark as known incidents
    calls: None
    args:
        line_ids - array, row number of each training line
        labels - array of str, label of each training line
        incidents - str; "listed" marks past incidents, "removed" leaves them out, "left-in" keeps them as if they were routine
        row_count - int, number of distinct rows in the whole dataset
    out: (row numbers to train on, bool array saying which rows are known incidents)
    """
    is_bad = labels != NORMAL_LABEL
    bad = np.zeros(row_count, dtype=bool)
    if incidents == "listed":
        bad[line_ids[is_bad]] = True
    elif incidents == "removed":
        line_ids = line_ids[~is_bad]
    return np.unique(line_ids), bad


# | Measuring

def find_incidents(labels, times):
    """
    description: Group anomalous lines into incidents: the same label, with no gap longer than INCIDENT_GAP_SECONDS
    calls: None
    args: labels (array of str), times (array of Unix times)
    out: array of incident numbers; -1 for normal lines
    """
    incidents = np.full(len(labels), -1)
    last_seen, current, count = {}, {}, 0
    for i in np.nonzero(labels != NORMAL_LABEL)[0]:
        label = labels[i]
        if label not in last_seen or times[i] - last_seen[label] > INCIDENT_GAP_SECONDS:
            current[label] = count
            count += 1
        last_seen[label] = times[i]
        incidents[i] = current[label]
    return incidents


def report(name, flagged, incidents):
    """
    description: Print how much a rule drops and how much of what matters it catches
    calls: None
    args: name (str), flagged (bool array, one per line), incidents (output of find_incidents)
    out: dict of the four measures, each from 0 to 1
    """
    is_anomaly = incidents >= 0
    result = {
        "dropped": 1 - flagged.mean(),
        "lines_caught": flagged[is_anomaly].mean(),
        "incidents_caught": len(set(incidents[flagged & is_anomaly])) / (incidents.max() + 1),
        "precision": is_anomaly[flagged].mean() if flagged.any() else 0.0,
    }
    print(f"{name:32}" + "  ".join(f"{key} {value:7.2%}" for key, value in result.items()))
    return result


if __name__ == "__main__":
    """
    description: Train on the first part of a labelled Loghub dataset and test on the rest, next to a simple level rule
    calls:
        load() - read the dataset
        training_rows() - pick what to learn from
        FamiliarityModel.fit() - learn from the first part
        report() - print the measures on the second part
    args: CLI arguments
    out: None
    """

    # | | | Initialise
    parser = argparse.ArgumentParser(description="Evaluate the model on a labelled dataset from https://github.com/logpai/loghub.")
    parser.add_argument('dataset', choices=PARSERS)
    parser.add_argument('path', help='The extracted .log file')
    parser.add_argument('--train-share', type=float, default=0.8, help='Share of the lines to train on, oldest first (default 0.8)')
    parser.add_argument('--max-lines', type=int, help='Read only this many lines')
    parser.add_argument('--min-level', type=int, default=DEFAULT_MIN_LEVEL, help=f'Lowest level to flag unfamiliar messages at (default {DEFAULT_MIN_LEVEL}, WARN)')
    parser.add_argument('--incidents', choices=["listed", "removed", "left-in"], default="listed", help='What to do with past incidents in the training part: list them for the model, remove them, or leave them in as if they were routine (default listed)')
    args = parser.parse_args()

    # | | | Operation
    rows, line_ids, labels, times = load(args.dataset, args.path, args.max_lines)
    split = int(len(line_ids) * args.train_share)
    # Reason: a random split would put near-copies of the test lines in training, so split by time
    train_ids, test_ids = line_ids[:split], line_ids[split:]
    known, bad = training_rows(train_ids, labels[:split], args.incidents, len(rows))
    model = FamiliarityModel(args.min_level).fit(rows[known], bad[known])

    incidents = find_incidents(labels[split:], times[split:])
    if incidents.max() < 0:
        sys.exit("The test part has no anomalies; use more lines or a smaller --train-share.")
    print(f"Trained on {split} lines ({len(known)} distinct, past incidents {args.incidents}). Testing on {len(test_ids)}: {(incidents >= 0).mean():.2%} anomalous, {incidents.max() + 1} incidents.")
    levels = rows[test_ids, 1].astype(int)
    if levels.any():
        report("Rule: every FATAL", levels >= FATAL, incidents)
        report("Rule: WARN and above", levels >= WARN, incidents)
    needed = np.unique(test_ids)
    flagged = np.zeros(len(rows), dtype=bool)
    flagged[needed] = score_rows(model, rows[needed])[1]
    report("Model", flagged[test_ids], incidents)
    if levels.any():
        report("Model + every FATAL", flagged[test_ids] | (levels >= FATAL), incidents)
