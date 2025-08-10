from enum import Enum

class Command(Enum):
    CREATE_TOPIC = 1
    GET_TOPICS = 2
    PUSH_MESSAGE = 3
    POP_MESSAGE = 4