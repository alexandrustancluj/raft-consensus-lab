import sys
import os
from threading import Thread, Timer
from concurrent import futures
import random

import grpc
import raft_pb2 as pb2
import raft_pb2_grpc as pb2_grpc

ID = int(sys.argv[1])
SERVERS_INFO = {}


class Server:
    def __init__(self):
        self.state = "F"
        self.term = 0
        self.id = ID
        self.voted = False
        self.leaderid = -1
        self.sleep = False
        self.timeout = None
        self.timer = None
        self.threads = []
        self.votes = []
        self.commitIndex = 0
        self.lastApplied = 0
        self.database = {}
        self.log = []
        self.nextIndex = []
        self.matchIndex = []
        self.start()

    def start(self):
        self.set_timeout()
        self.timer = Timer(0, self.follower_declaration)
        self.timer.start()

    def set_timeout(self):
        if self.sleep:
            return
        self.timeout = random.uniform(0.150, 0.300)

    def restart_timer(self, time, func):
        if self.timer:
            self.timer.cancel()
        self.timer = Timer(time, func)
        self.timer.start()

    def update_state(self, state):
        if self.sleep:
            return
        self.state = state

    def update_term(self, term):
        if self.sleep:
            return
        self.voted = False
        self.term = term

    def follower_declaration(self):
        if self.sleep:
            return
        self.update_state("F")
        print(f"I am a follower. Term: {self.term}")
        self.restart_timer(self.timeout, self.follower_action)

    def follower_action(self):
        if self.sleep or self.state != "F":
            return
        print("The leader is dead")
        self.leaderid = -1
        self.candidate_declaration()

    def candidate_declaration(self):
        if self.sleep:
            return
        self.update_term(self.term + 1)
        self.update_state("C")
        self.voted = True
        self.leaderid = self.id
        print(f"I am a candidate. Term: {self.term}")
        print(f"Voted for node {self.id}")
        self.restart_timer(self.timeout, self.candidate_action)
        self.candidate_election()

    def candidate_election(self):
        if self.sleep or self.state != "C":
            return
        self.votes = [0 for _ in range(len(SERVERS_INFO))]
        self.threads = []
        for k, v in SERVERS_INFO.items():
            if k == ID:
                self.votes[k] = 1
                continue
            self.threads.append(Thread(target=self.request, args=(k, v)))
        for t in self.threads:
            t.start()

    def candidate_action(self):
        if self.sleep or self.state != "C":
            return
        for t in self.threads:
            t.join(0)

        print("Votes received")

        if sum(self.votes) > (len(self.votes) // 2):
            self.timeout = 0.050
            self.leader_declaration()
        else:
            self.set_timeout()
            self.follower_declaration()

    def leader_declaration(self):
        if self.sleep:
            return
        self.update_state("L")
        print(f"I am a leader, Term: {self.term}")
        self.leaderid = self.id
        self.nextIndex = [(len(self.log) + 1) for _ in SERVERS_INFO]
        self.matchIndex = [0 for _ in SERVERS_INFO]
        self.leader_action()

    def leader_action(self):
        if self.sleep or self.state != "L":
            return
        self.threads = []
        for k, v in SERVERS_INFO.items():
            if k == ID:
                continue
            self.threads.append(Thread(target=self.heartbeat, args=(k, v)))
        for t in self.threads:
            t.start()
        self.restart_timer(self.timeout, self.leader_check)

    def leader_check(self):
        if self.sleep or self.state != "L":
            return
        for t in self.threads:
            t.join(0)

        self.nextIndex[ID] = len(self.log) + 1
        self.matchIndex[ID] = len(self.log)

        commits = sum(1 for element in self.matchIndex if element >= self.commitIndex + 1)

        if commits > (len(self.matchIndex) // 2):
            self.commitIndex += 1

        while self.commitIndex > self.lastApplied:
            entry = self.log[self.lastApplied]["update"]
            self.database[entry["key"]] = entry["value"]
            self.lastApplied += 1

        self.leader_action()

    def request(self, id, address):
        if self.sleep or self.state != "C":
            return

        channel = grpc.insecure_channel(address)
        stub = pb2_grpc.ServiceStub(channel)
        last_log_term = 0 if len(self.log) == 0 else self.log[-1]["term"]
        message = pb2.RequestTermIdMessage(
            term=int(self.term),
            id=int(self.id),
            last_log_index=len(self.log),
            last_log_term=last_log_term,
        )
        try:
            response = stub.RequestVote(message)
            if response.term > self.term:
                self.update_term(response.term)
                self.set_timeout()
                self.follower_declaration()
            elif response.result:
                self.votes[id] = 1
        except grpc.RpcError:
            return

    def heartbeat(self, id, address):
        if self.sleep or (self.state != "L"):
            return

        channel = grpc.insecure_channel(address)
        stub = pb2_grpc.ServiceStub(channel)

        entries = []
        if self.nextIndex[id] <= len(self.log):
            entries = [self.log[self.nextIndex[id] - 1]]

        prev_log_term = 0
        if self.nextIndex[id] > 1:
            prev_log_term = self.log[self.nextIndex[id] - 2]["term"]

        message = pb2.AppendTermIdMessage(
            term=int(self.term),
            id=int(self.id),
            prev_log_index=self.nextIndex[id] - 1,
            prev_log_term=prev_log_term,
            entries=entries,
            leader_commit=self.commitIndex,
        )

        try:
            response = stub.AppendEntries(message)
            if response.term > self.term:
                self.update_term(response.term)
                self.set_timeout()
                self.follower_declaration()
            else:
                if response.result:
                    if len(entries) != 0:
                        self.matchIndex[id] = self.nextIndex[id]
                        self.nextIndex[id] += 1
                else:
                    self.nextIndex[id] = max(1, self.nextIndex[id] - 1)
                    self.matchIndex[id] = min(self.matchIndex[id], (self.nextIndex[id] - 1))
        except grpc.RpcError:
            return

    def gotosleep(self, period):
        self.sleep = True
        self.restart_timer(int(period), self.wakeup)

    def wakeup(self):
        self.sleep = False
        if self.state == "L":
            self.leader_action()
        elif self.state == "C":
            self.candidate_action()
        else:
            self.follower_action()


class Handler(pb2_grpc.ServiceServicer, Server):
    def __init__(self):
        super().__init__()

    def _check_suspended(self, context):
        if self.sleep:
            context.set_details("Server suspended")
            context.set_code(grpc.StatusCode.UNAVAILABLE)
            return True
        return False

    def RequestVote(self, request, context):
        if self._check_suspended(context):
            return pb2.TermResultMessage()

        reply = {"term": int(self.term), "result": False}

        if request.term > self.term:
            self.update_term(request.term)
            self.follower_declaration()

        if request.term == self.term and not self.voted and self.state == "F":
            last_log_index = len(self.log)
            last_log_term = 0 if last_log_index == 0 else self.log[-1]["term"]

            log_ok = (request.last_log_term > last_log_term) or (
                request.last_log_term == last_log_term and request.last_log_index >= last_log_index
            )

            if log_ok:
                self.voted = True
                self.leaderid = request.id
                print(f"Voted for node {request.id}")
                reply = {"term": int(self.term), "result": True}
                self.restart_timer(self.timeout, self.follower_action)

        return pb2.TermResultMessage(**reply)

    def AppendEntries(self, request, context):
        if self._check_suspended(context):
            return pb2.TermResultMessage()

        reply = {"term": int(self.term), "result": False}

        if request.term >= self.term:
            if request.term > self.term or self.state != "F":
                self.update_term(request.term)
                self.follower_declaration()
            self.leaderid = request.id

            if len(self.log) < request.prev_log_index:
                if self.state == "F":
                    self.restart_timer(self.timeout, self.follower_action)
            else:
                if len(self.log) > request.prev_log_index:
                    self.log = self.log[: request.prev_log_index]

                if len(request.entries) != 0:
                    entry = request.entries[0]
                    self.log.append(
                        {
                            "term": entry.term,
                            "update": {
                                "command": entry.update.command,
                                "key": entry.update.key,
                                "value": entry.update.value,
                            },
                        }
                    )

                if request.leader_commit > self.commitIndex:
                    self.commitIndex = min(request.leader_commit, len(self.log))
                    while self.commitIndex > self.lastApplied:
                        update = self.log[self.lastApplied]["update"]
                        self.database[update["key"]] = update["value"]
                        self.lastApplied += 1

                reply = {"term": int(self.term), "result": True}
                self.restart_timer(self.timeout, self.follower_action)

        return pb2.TermResultMessage(**reply)

    def Suspend(self, request, context):
        if self._check_suspended(context):
            return pb2.EmptyMessage()

        period = request.period
        print(f"Command from client: suspend {period}")
        self.gotosleep(period)
        print(f"Sleeping for {period} seconds")
        return pb2.EmptyMessage()

    def GetLeader(self, request, context):
        if self._check_suspended(context):
            return pb2.LeaderMessage()

        print("Command from client: getleader")
        if self.leaderid != -1:
            reply = {"leader": int(self.leaderid), "address": SERVERS_INFO[self.leaderid]}
            print(f"{int(self.leaderid)} {SERVERS_INFO[self.leaderid]}")
            return pb2.LeaderMessage(**reply)
        return pb2.LeaderMessage()

    def SetVal(self, request, context):
        if self._check_suspended(context):
            return pb2.SuccessMessage()

        reply = {"success": False}
        if self.state == "L":
            self.log.append(
                {
                    "term": self.term,
                    "update": {"command": "set", "key": request.key, "value": request.value},
                }
            )
            reply = {"success": True}
        elif self.state == "F" and self.leaderid != -1:
            channel = grpc.insecure_channel(SERVERS_INFO[self.leaderid])
            stub = pb2_grpc.ServiceStub(channel)
            message = pb2.KeyValMessage(key=request.key, value=request.value)
            try:
                response = stub.SetVal(message)
                reply = {"success": response.success}
            except grpc.RpcError:
                print("Leader is not available")
        return pb2.SuccessMessage(**reply)

    def GetVal(self, request, context):
        if self._check_suspended(context):
            return pb2.SuccessValMessage()

        if request.key in self.database:
            return pb2.SuccessValMessage(success=True, value=self.database[request.key])
        return pb2.SuccessValMessage(success=False, value="None")


def serve():
    print(f"The server starts at {SERVERS_INFO[ID]}")
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    pb2_grpc.add_ServiceServicer_to_server(Handler(), server)
    server.add_insecure_port(SERVERS_INFO[ID])
    try:
        server.start()
        server.wait_for_termination()
    except grpc.RpcError:
        print("Unexpected Error")
        os._exit(0)
    except KeyboardInterrupt:
        print("Shutting Down")
        os._exit(0)


def configuration():
    with open("Config.conf") as f:
        global SERVERS_INFO
        for line in f:
            if line.strip():
                parts = line.split()
                id, address, port = parts[0], parts[1], parts[2]
                SERVERS_INFO[int(id)] = f"{address}:{port}"


def run():
    configuration()
    serve()


if __name__ == "__main__":
    run()
