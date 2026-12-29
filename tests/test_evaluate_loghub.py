import io
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

import numpy as np

from logfltrd.proto_schemas import log_pb2
from scripts.evaluate_loghub import find_incidents, load, report, training_rows

BGL_LINES = """\
- 1117838570 2005.06.03 R02 2005-06-03-15.42.50 R02 RAS KERNEL INFO 12 parity errors corrected
- 1117838571 2005.06.03 R02 2005-06-03-15.42.51 R02 RAS KERNEL INFO 7 parity errors corrected
KERNDTLB 1117838573 2005.06.03 R02 2005-06-03-15.42.53 R02 RAS KERNEL FATAL data TLB error interrupt
cut short
"""


class TestLoad(unittest.TestCase):
    def load(self, dataset, text, **kwargs):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder, "sample.log")
            path.write_text(text)
            return load(dataset, path, **kwargs)

    def test_bgl(self):
        rows, line_ids, labels, times = self.load("bgl", BGL_LINES)
        self.assertEqual(rows.tolist(), [["[NUM] parity errors corrected", log_pb2.LOG_LEVEL_INFO],
                                         ["data TLB error interrupt", log_pb2.LOG_LEVEL_FATAL]])
        self.assertEqual(line_ids.tolist(), [0, 0, 1])
        self.assertEqual(labels.tolist(), ["-", "-", "KERNDTLB"])
        self.assertEqual(times[0], 1117838570)

    def test_thunderbird_has_no_level(self):
        line = "- 1131523501 2005.11.09 aadmin1 Nov 10 00:05:01 src@aadmin1 in.tftpd[14620]: tftp: client does not accept options\n"
        rows, _, _, _ = self.load("thunderbird", line)
        self.assertEqual(rows.tolist(), [["in.tftpd[[NUM]]: tftp: client does not accept options", log_pb2.LOG_LEVEL_UNSPECIFIED]])

    def test_max_lines(self):
        self.assertEqual(len(self.load("bgl", BGL_LINES, max_lines=2)[1]), 2)


class TestTrainingRows(unittest.TestCase):
    def test_past_incidents_can_be_listed_removed_or_left_in(self):
        line_ids, labels = np.array([0, 1, 0, 2]), np.array(["-", "A", "-", "-"])
        expected = {"listed": ([0, 1, 2], [1]), "removed": ([0, 2], []), "left-in": ([0, 1, 2], [])}
        for incidents, (known, bad) in expected.items():
            rows, is_bad = training_rows(line_ids, labels, incidents, row_count=4)
            self.assertEqual((rows.tolist(), np.nonzero(is_bad)[0].tolist()), (known, bad), incidents)


class TestMeasures(unittest.TestCase):
    def test_incidents_split_by_label_and_gap(self):
        labels = np.array(["A", "-", "A", "B", "A"])
        times = np.array([0, 1, 500, 501, 2000])
        self.assertEqual(find_incidents(labels, times).tolist(), [0, -1, 0, 1, 2])

    def test_report(self):
        with redirect_stdout(io.StringIO()):
            result = report("test", np.array([True, False, True, False]), np.array([0, 0, -1, 1]))
        self.assertEqual(result["dropped"], 0.5)
        self.assertAlmostEqual(result["lines_caught"], 1 / 3)
        self.assertEqual(result["incidents_caught"], 0.5)
        self.assertEqual(result["precision"], 0.5)


if __name__ == "__main__":
    unittest.main()
