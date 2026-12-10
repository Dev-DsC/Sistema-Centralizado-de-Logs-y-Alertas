from enum import StrEnum


class Level(StrEnum):
    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"

    @property
    def no(self) -> int:
        return LEVEL_NUMBERS[self]


LEVEL_NUMBERS: dict[Level, int] = {
    Level.DEBUG: 10,
    Level.INFO: 20,
    Level.WARNING: 30,
    Level.ERROR: 40,
    Level.CRITICAL: 50,
}
_BY_NUMBER = {v: k for k, v in LEVEL_NUMBERS.items()}


def level_from_number(no: int) -> Level:
    return _BY_NUMBER[no]
