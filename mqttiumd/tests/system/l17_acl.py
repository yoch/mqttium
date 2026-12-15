#!/usr/bin/env python3
"""The `acl_file` matrix, run with Mosquitto's own clients against mqttiumd or
against the installed Mosquitto 2.1.4: both must give the outcomes below.

    python3 l17_acl.py --dir DIR [--broker BIN | --mosquitto]

Every outcome is what Mosquitto 2.1.4 was observed to do (a SUBSCRIBE is
always granted and the read right is checked per message; a PUBLISH without
the write right is answered and not routed, its connection kept; a Will
without the write right is dropped when it fires; `check_retain_source`).
Standard library only; every process is bounded and reaped.
"""

from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import mosquitto_clients as mc  # noqa: E402

PASSWORD = "pw"
USERS = ["bob", "alice", "writer", "dave", "eve", "e/f", "$u"]

ACL = """\
# anonymous section
topic read anon/#
topic write anonw/#

user bob
topic read home/#
topic deny home/secret

user alice
topic readwrite #
topic readwrite $c/#
topic readwrite $u/#

user writer
topic write ret/#
topic write home/#

user dave
topic read zone/#
topic deny devices/dave/secret

pattern read devices/%u/#
pattern readwrite clients/%c/#
pattern deny zone/%u
pattern readwrite %c/#
pattern readwrite %u/#
pattern read d/x-%u-y/#
pattern read e/#
pattern deny e/x-%u-y/#
"""

# The same file without `write ret/#` for writer: the producer loses its right.
ACL_REVOKED = ACL.replace("topic write ret/#\n", "")


class Run:
    def __init__(self, processes: mc.Processes, port: int, directory: Path) -> None:
        self.processes = processes
        self.port = port
        self.directory = directory
        self.clients = 0

    def who(self, user: str | None, *args: str) -> list[str]:
        """Where to connect and as whom. Every client names its ClientID
        (`-i`), unless `args` already does: the matrix judges access rules,
        not the assignment of a ClientID to an empty one."""
        base = ["-h", "127.0.0.1", "-p", str(self.port)]
        if "-i" not in args:
            self.clients += 1
            base += ["-i", f"l17acl-{self.clients}"]
        return base if user is None else [*base, "-u", user, "-P", PASSWORD]

    def subscriber(self, user: str | None, *args: str, wait: int = 4):
        return self.processes.spawn(["mosquitto_sub", *self.who(user, *args), "-W", str(wait), "-v", *args])

    def received(self, process) -> list[str]:
        _, out, _ = self.processes.reap(process, timeout=12)
        return sorted(line for line in out.splitlines() if line and not line.startswith("Client "))

    def pub(self, user: str | None, *args: str, lines: str | None = None) -> str:
        argv = ["mosquitto_pub", *self.who(user, *args), "-d", *args]
        if lines is None:
            _, out, err = mc.run(argv)
            return out + err
        try:
            done = subprocess.run(argv, input=lines, capture_output=True, text=True, timeout=mc.CLIENT_TIMEOUT)
        except subprocess.TimeoutExpired:
            return "timed out"
        return done.stdout + done.stderr


def acks(text: str) -> list[str]:
    """The acknowledgements `mosquitto_pub -d` reports, reason codes included."""
    found = []
    for line in text.splitlines():
        if "received PUBACK" in line or "received PUBREC" in line or "received PUBCOMP" in line:
            kind = line.split("received ")[1].split(" ")[0]
            rc = line.split("RC:")[1].rstrip(")") if "RC:" in line else "-"
            found.append(f"{kind} {rc}")
    # `-d` prints no reason code for a PUBREC; a refusal is also reported so.
    refused = text.count("failed: Not authorized")
    if refused:
        found.append(f"not authorized {refused}")
    return found


def settle() -> None:
    time.sleep(0.8)


def matrix(run: Run, restart) -> dict[str, object]:
    out: dict[str, object] = {}
    observer = run.subscriber("alice", "-t", "#", "-t", "$SYS/x", "-V", "mqttv5", wait=90)
    settle()

    # R1: every SUBSCRIBE granted; the read right checked per message.
    for version in ("mqttv5", "mqttv311"):
        bob = run.subscriber("bob", "-d", "-V", version, "-q", "1", "-t", "home/secret", "-t", "home/#", "-t", "x/#")
        settle()
        for topic in ("home/a", "home/secret", "x/y"):
            run.pub("alice", "-q", "1", "-t", topic, "-m", f"r1 {topic}")
        _, text, _ = run.processes.reap(bob, timeout=12)
        out[f"r1 suback {version}"] = [line for line in text.splitlines() if line.startswith("Subscribed")]
        out[f"r1 bob receives {version}"] = sorted(
            line for line in text.splitlines() if line and not line.startswith(("Client ", "Subscribed", "Timed"))
        )

    # R2/R3: a PUBLISH without the write right, two in one connection.
    for version in ("mqttv5", "mqttv311"):
        for qos in ("0", "1", "2"):
            text = run.pub("bob", "-V", version, "-q", qos, "-t", f"home/bob{qos}-{version}", "-l", lines="one\ntwo\n")
            out[f"r2 bob q{qos} {version}"] = acks(text)

    # R4: a Will its user may not write is dropped when it fires.
    for version in ("mqttv5", "mqttv311"):
        for user in ("bob", "writer"):
            client = run.processes.spawn(
                ["mosquitto_sub", *run.who(user), "-V", version, "-t", "none/x", "--will-topic",
                 f"home/will-{user}-{version}", "--will-payload", "w", "--will-qos", "1"]
            )
            settle()
            client.send_signal(signal.SIGKILL)
            run.processes.reap(client)
    settle()

    # R5: no client publishes under $SYS.
    for version in ("mqttv5", "mqttv311"):
        out[f"r5 alice $SYS {version}"] = acks(run.pub("alice", "-V", version, "-q", "1", "-t", "$SYS/x", "-m", "x"))

    # R6: the anonymous section.
    anon = run.subscriber(None, "-V", "mqttv5", "-t", "anon/#", "-t", "home/#", "-t", "devices/#")
    eve = run.subscriber("eve", "-V", "mqttv5", "-t", "anon/#")
    settle()
    for topic in ("anon/a", "home/b", "devices//x"):
        run.pub("alice", "-q", "1", "-t", topic, "-m", "r6")
    out["r6 anonymous write anonw"] = acks(run.pub(None, "-V", "mqttv5", "-q", "1", "-t", "anonw/x", "-m", "w"))
    out["r6 anonymous write anon"] = acks(run.pub(None, "-V", "mqttv5", "-q", "1", "-t", "anon/x", "-m", "w"))
    out["r6 anonymous receives"] = run.received(anon)
    out["r6 eve receives"] = run.received(eve)

    # R7: patterns and the two tiers.
    dave = run.subscriber("dave", "-V", "mqttv5", "-i", "dcli", "-t", "devices/#", "-t", "zone/#", "-t", "clients/#")
    dave_plus = run.subscriber("dave", "-V", "mqttv5", "-i", "+", "-t", "devices/#", "-t", "zone/#")
    dave_slash = run.subscriber("dave", "-V", "mqttv5", "-i", "p/q", "-t", "clients/#")
    ef = run.subscriber("e/f", "-V", "mqttv5", "-i", "ef", "-t", "devices/#")
    settle()
    for topic in ("devices/dave/x", "devices/dave/secret", "devices/bob/x", "zone/dave", "zone/other",
                  "clients/dcli/x", "clients/zz/x", "clients/p/q/x", "devices/e/f/x"):
        run.pub("alice", "-q", "1", "-t", topic, "-m", "r7")
    out["r7 dave write own %c"] = acks(run.pub("dave", "-V", "mqttv5", "-i", "dcli-w", "-q", "1",
                                             "-t", "clients/dcli-w/x", "-m", "w"))
    out["r7 dave write other %c"] = acks(run.pub("dave", "-V", "mqttv5", "-i", "dcli-w", "-q", "1",
                                               "-t", "clients/zz/x", "-m", "w"))
    out["r7 dave receives"] = run.received(dave)
    out["r7 dave with ClientID + receives"] = run.received(dave_plus)
    out["r7 dave with ClientID p/q receives"] = run.received(dave_slash)
    out["r7 e/f receives"] = run.received(ef)

    # R13: a rule reaches a topic that starts with `$` only when its own text
    # does, before substitution: `%c/#` and `%u/#` give nothing to the
    # ClientID `$c` nor to the user `$u`.
    dollar_c = run.subscriber(None, "-V", "mqttv5", "-i", "$c", "-t", "$c/#", wait=6)
    dollar_u = run.subscriber("$u", "-V", "mqttv5", "-t", "$u/#", wait=6)
    # R14: a pattern with `%u` inside a level is literal text for a named
    # user and never applies to an anonymous client, as a grant or a deny.
    partial_anon = run.subscriber(None, "-V", "mqttv5", "-t", "d/#", "-t", "e/#", wait=6)
    partial_dave = run.subscriber("dave", "-V", "mqttv5", "-t", "d/#", "-t", "e/#", wait=6)
    settle()
    out["r13 ClientID $c writes $c/x"] = acks(run.pub(None, "-V", "mqttv5", "-i", "$c", "-q", "1",
                                                   "-t", "$c/x", "-m", "w"))
    out["r13 user $u writes $u/x"] = acks(run.pub("$u", "-V", "mqttv5", "-q", "1", "-t", "$u/x", "-m", "w"))
    for topic in ("$c/y", "$u/y", "d/x-%u-y/z", "d/x-dave-y/z", "e/x-%u-y/z", "e/x-dave-y/z", "e/q"):
        run.pub("alice", "-q", "1", "-t", topic, "-m", "r13")
    out["r13 ClientID $c receives"] = run.received(dollar_c)
    out["r13 user $u receives"] = run.received(dollar_u)
    out["r14 anonymous receives"] = run.received(partial_anon)
    out["r14 dave receives"] = run.received(partial_dave)

    out["observer receives"] = run.received(observer)

    # R9: retained, with the producer's right then removed and given back.
    run.pub("writer", "-r", "-q", "1", "-t", "ret/a", "-m", "kept")
    # Each step after the first reloads the access file (SIGHUP). A broker
    # that does not survive the signal fails every later row loudly, rather
    # than pass the "not served" rows by accident; one that ignores it serves
    # the revoked producer's message, which fails "revoked".
    reloaded = True
    for step, acl in (("before", None), ("revoked", ACL_REVOKED), ("regranted", ACL)):
        if acl is not None and reloaded:
            reloaded = restart(acl)
        for user in ("alice", "bob"):
            if not reloaded:
                out[f"r9 {step} {user} served"] = ["needs reload: the broker exited at SIGHUP"]
                continue
            _, text, _ = mc.sub(*run.who(user), "-v", "-t", "ret/#", "-C", "1", wait=2)
            out[f"r9 {step} {user} served"] = [line for line in text.splitlines() if line.startswith("ret/")]
    return out


def expected(check_retain_source: bool) -> dict[str, object]:
    granted = ["Subscribed (mid: 1): 1, 1, 1"]
    refused_v5 = {
        "0": [],
        "1": ["PUBACK 135", "PUBACK 135", "not authorized 2"],
        "2": ["PUBREC -", "PUBREC -", "not authorized 2"],
    }
    plain_v311 = {"0": [], "1": ["PUBACK 0", "PUBACK 0"], "2": ["PUBREC -", "PUBREC -", "PUBCOMP 0", "PUBCOMP 0"]}
    e: dict[str, object] = {
        "r1 suback mqttv5": granted,
        "r1 suback mqttv311": granted,
        "r1 bob receives mqttv5": ["home/a r1 home/a"],
        "r1 bob receives mqttv311": ["home/a r1 home/a"],
        "r5 alice $SYS mqttv5": ["PUBACK 135", "not authorized 1"],
        "r5 alice $SYS mqttv311": ["PUBACK 0"],
        "r6 anonymous write anonw": ["PUBACK 0"],
        "r6 anonymous write anon": ["PUBACK 135", "not authorized 1"],
        "r6 anonymous receives": ["anon/a r6"],
        "r6 eve receives": [],
        "r7 dave write own %c": ["PUBACK 0"],
        "r7 dave write other %c": ["PUBACK 135", "not authorized 1"],
        "r7 dave receives": sorted(["devices/dave/x r7", "zone/dave r7", "zone/other r7", "clients/dcli/x r7"]),
        "r7 dave with ClientID + receives": sorted(["zone/dave r7", "zone/other r7"]),
        "r7 dave with ClientID p/q receives": [],
        "r7 e/f receives": [],
        "r13 ClientID $c writes $c/x": ["PUBACK 135", "not authorized 1"],
        "r13 user $u writes $u/x": ["PUBACK 135", "not authorized 1"],
        "r13 ClientID $c receives": [],
        "r13 user $u receives": [],
        "r14 anonymous receives": sorted(["e/x-%u-y/z r13", "e/x-dave-y/z r13", "e/q r13"]),
        "r14 dave receives": sorted(["d/x-%u-y/z r13", "e/x-dave-y/z r13", "e/q r13"]),
        "r9 before alice served": ["ret/a kept"],
        "r9 before bob served": [],
        "r9 revoked alice served": [] if check_retain_source else ["ret/a kept"],
        "r9 revoked bob served": [],
        "r9 regranted alice served": ["ret/a kept"],
        "r9 regranted bob served": [],
    }
    for qos in ("0", "1", "2"):
        e[f"r2 bob q{qos} mqttv5"] = refused_v5[qos]
        e[f"r2 bob q{qos} mqttv311"] = plain_v311[qos]
    # Only the writer's Will, the allowed writes and the publications of
    # alice reach the observer: nothing bob was refused, nothing under $SYS.
    e["observer receives"] = sorted(
        [f"home/a r1 home/a"] * 2 + [f"home/secret r1 home/secret"] * 2 + [f"x/y r1 x/y"] * 2
        + ["home/will-writer-mqttv5 w", "home/will-writer-mqttv311 w", "anon/a r6", "home/b r6",
           "devices//x r6", "anonw/x w", "clients/dcli-w/x w"]
        + [f"{t} r7" for t in ("devices/dave/x", "devices/dave/secret", "devices/bob/x", "zone/dave",
                                "zone/other", "clients/dcli/x", "clients/zz/x", "clients/p/q/x",
                                "devices/e/f/x")]
        + [f"{t} r13" for t in ("d/x-%u-y/z", "d/x-dave-y/z", "e/x-%u-y/z", "e/x-dave-y/z", "e/q")]
    )
    return e


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--dir", required=True)
    parser.add_argument("--broker", default=os.environ.get("MQTTIUMD_BIN", "mqttiumd"))
    parser.add_argument("--mosquitto", action="store_true")
    parser.add_argument("--check-retain-source", choices=("default", "false"), default="default")
    args = parser.parse_args(argv)
    directory = Path(args.dir).resolve()
    directory.mkdir(parents=True, exist_ok=True)
    port = mc.free_port()
    pwfile, aclfile, conf = directory / "pwfile", directory / "acl", directory / "acl.conf"
    pwfile.unlink(missing_ok=True)
    pwfile.touch(mode=0o600)
    for user in USERS:
        code, _, err = mc.passwd("-b", str(pwfile), user, PASSWORD)
        if code != 0:
            raise mc.Failed(f"mosquitto_passwd {user}: {err.strip()}")
    aclfile.write_text(ACL)
    aclfile.chmod(0o600)
    lines = [f"listener {port} 127.0.0.1", "allow_anonymous true", f"password_file {pwfile}",
             f"acl_file {aclfile}", "persistence false"]
    if args.check_retain_source == "false":
        lines.append("check_retain_source false")
    if not args.mosquitto:
        lines.append(f"mqttiumd_events {directory / 'events.jsonl'}")
    conf.write_text("\n".join(lines) + "\n")
    with mc.Processes() as processes:
        log = directory / ("mosquitto.log" if args.mosquitto else "broker.log")
        if args.mosquitto:
            broker = mc.start_mosquitto(processes, conf, "127.0.0.1", port, log)
        else:
            broker = mc.start_mqttiumd(processes, args.broker, conf, "127.0.0.1", port, log)

        def reload(acl: str) -> bool:
            """Rewrites the access file and sends SIGHUP; whether the
            broker is still running afterwards."""
            aclfile.write_text(acl)
            broker.send_signal(signal.SIGHUP)
            time.sleep(1.0)
            return broker.poll() is None

        outcome = matrix(Run(processes, port, directory), reload)
        processes.stop(broker)
    want = expected(args.check_retain_source == "default")
    failures = 0
    for name in sorted(want):
        got = outcome.get(name)
        ok = got == want[name]
        failures += not ok
        print(f"{'PASS' if ok else 'FAIL'} {name}: {got}" + ("" if ok else f" (expected {want[name]})"))
    print(f"{len(want) - failures}/{len(want)} as expected")
    return 1 if failures else 0


if __name__ == "__main__":
    try:
        sys.exit(main(sys.argv[1:]))
    except mc.Failed as failure:
        print(f"FAIL: {failure}", file=sys.stderr)
        sys.exit(1)
