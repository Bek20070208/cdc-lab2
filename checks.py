"""Additional local regression tests. Run with python -m unittest checks."""
import unittest

from node import Node


def packet(source, seq, kind, data):
    return {"source": source, "seq": seq, "kind": kind, "data": data}


class NodeTests(unittest.TestCase):
    def setUp(self):
        self.c = Node("node-c", ["node-a", "node-b"])

    def test_delayed_chat_and_retries(self):
        a, b = Node("node-a", ["node-b", "node-c"]), Node("node-b", ["node-a", "node-c"])
        a.say("question")
        question = packet("node-a", 1, *a.queues["node-b"].get())
        b.receive(question)
        b.say("answer")
        answer = packet("node-b", 1, *b.queues["node-c"].get())
        self.c.receive(answer)
        self.c.receive(answer)
        self.assertEqual(self.c.log, [])
        self.assertEqual(self.c.lamport, 0)
        self.assertEqual(self.c.vc, {})

        self.c.receive(question)
        self.c.receive(question)
        self.assertEqual([m["text"] for m in self.c.log], ["question", "answer"])
        self.assertEqual(self.c.vc, {"node-a": 1, "node-b": 2, "node-c": 2})
        self.assertEqual(self.c.lamport, 4)
        self.assertEqual(self.c.say("answer")["lamport"], 5)
        self.assertEqual(len(self.c.log), 3)  # Equal text can be a different send.

    def test_overlapping_snapshots_and_lost_ack(self):
        self.assertEqual(self.c.handle("GET", "/snapshot/unknown", {})[0], 404)
        self.c.record("s1")
        self.c.receive(packet("node-b", 1, "marker", "s1"))
        payment = packet("node-a", 1, "transfer", 15)
        self.c.receive(payment)
        self.c.record("s2")
        self.c.receive(payment)
        self.c.receive(packet("node-a", 2, "marker", "s1"))
        self.c.receive(packet("node-b", 2, "transfer", 10))
        self.c.receive(packet("node-b", 3, "marker", "s2"))
        self.c.receive(packet("node-a", 3, "marker", "s2"))
        self.assertEqual(self.c.balance, 1025)
        self.assertEqual(self.c.snapshots["s1"].result(), {
            "done": True, "balance": 1000, "in_flight": {"node-a": [15], "node-b": []}})
        self.assertEqual(self.c.snapshots["s2"].result(), {
            "done": True, "balance": 1015, "in_flight": {"node-a": [], "node-b": [10]}})

    def test_reordered_writes_and_independent_keys(self):
        versions = [{"value": "a", "vc": {"node-a": 1}},
                    {"value": "b", "vc": {"node-b": 1}},
                    {"value": "aa", "vc": {"node-a": 2}}]
        for i in [2, 0, 1, 2]:
            self.c.save_version("k", versions[i])
        self.assertCountEqual(self.c.store["k"], [versions[1], versions[2]])
        merged = self.c.put("k", "done", {"node-a": 2, "node-b": 1})
        self.assertEqual(self.c.store["k"], [merged])
        self.assertEqual(self.c.put("k", "again", {})["vc"], {"node-c": 2})
        self.assertEqual(self.c.put("other", 10, {})["vc"], {"node-c": 1})
        self.assertEqual(self.c.say("hello")["vc"], {"node-c": 1})


if __name__ == "__main__":
    unittest.main()
