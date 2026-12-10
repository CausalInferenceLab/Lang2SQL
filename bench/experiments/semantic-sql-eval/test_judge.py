import json
import unittest

from judge import RUBRIC, comparison, parse_answer, payload_for


class JudgeTests(unittest.TestCase):
    def test_requests_share_context_and_rubric(self):
        context = {
            "question": "Which school?",
            "submission": {"result": {"rows": [["A", 2]]}},
        }
        llm = payload_for("llm", "openai-test", context)
        jev = payload_for("jev", "jev-test", context)
        self.assertEqual(json.loads(llm["input"]), context)
        self.assertEqual(llm["input"], jev["state"])
        self.assertTrue(llm["instructions"].startswith(RUBRIC))
        self.assertEqual(jev["questions"]["verdict"]["instructions"], RUBRIC)
        self.assertEqual(
            set(jev["questions"]["verdict"]["criteria"]), {"correct", "incorrect"}
        )

    def test_jev_uses_choice_as_verdict(self):
        result = parse_answer(
            "jev",
            {
                "model": "jev-test",
                "answers": {
                    "verdict": {
                        "type": "choice",
                        "choice": "incorrect",
                        "confidence": 0.51,
                    },
                },
            },
        )
        self.assertEqual(result["verdict"], "incorrect")
        self.assertNotIn("confidence", result)

    def test_comparison_retains_both_directions_and_excludes_api_failure(self):
        report = comparison(
            [
                {
                    "run": "374",
                    "ex": 0,
                    "submission_status": "incorrect",
                    "judgments": {
                        "llm": {"verdict": "correct", "reference_conflict": True}
                    },
                },
                {
                    "run": "374",
                    "ex": 1,
                    "submission_status": "correct",
                    "judgments": {"llm": {"verdict": "incorrect"}},
                },
                {"run": "374", "ex": 0, "submission_status": "failed", "judgments": {}},
                {
                    "run": "374",
                    "ex": 1,
                    "submission_status": "correct",
                    "judgments": {"llm": {"error": "http_429"}},
                },
            ],
            ["llm"],
        )["374"]
        self.assertEqual(report["planned"], 4)
        self.assertEqual(report["no_sql"], 1)
        self.assertEqual(report["ex_correct"], 2)
        self.assertEqual(
            report["llm"],
            {
                "correct": 1,
                "accuracy": None,
                "missing": 1,
                "ex_0_semantic_correct": 1,
                "ex_1_semantic_incorrect": 1,
            },
        )
        self.assertEqual(report["reference_conflicts_flagged"], 1)


if __name__ == "__main__":
    unittest.main()
