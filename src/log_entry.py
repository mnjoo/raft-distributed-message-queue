from dataclasses import dataclass
from command import Command
@dataclass
class LogEntry():
    command: Command
    term: int
    body: dict
    
    def to_dict(self):
        return {
            "command": self.command.name, 
            "term": self.term,
            "body": self.body
        }

    @staticmethod
    def from_dict(data):
        return LogEntry(
            command=Command[data["command"]],
            term=data["term"],
            body=data["body"]
        )