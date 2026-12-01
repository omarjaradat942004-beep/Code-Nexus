from typing import Any
from abc import ABC, abstractmethod


class DataProcessor(ABC):

    def __init__(self) -> None:
        self.storage: list[str] = []
        self.rank: int = -1

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    def output(self) -> tuple[int, str]:
        self.rank += 1
        self.last_item: str = self.storage.pop(0)
        return (self.rank, self.last_item)


class NumericProcessor(DataProcessor):

    def validate(self, data: Any) -> bool:
        if isinstance(data, (int, float)) and not isinstance(data, bool):
            return True

        elif isinstance(data, list):
            for index in data:
                if (
                    not isinstance(index, (int, float))
                    or isinstance(index, bool)
                ):
                    return False
            return True

        return False

    def ingest(self, data: float | int | list[int | float]) -> None:
        if not self.validate(data):
            raise ValueError()

        if isinstance(data, (int, float)) and not isinstance(data, bool):
            self.storage.append(str(data))

        elif isinstance(data, list):
            for index in data:
                self.storage.append(str(index))


class TextProcessor(DataProcessor):

    def validate(self, data: Any) -> bool:
        if isinstance(data, str):
            return True

        elif isinstance(data, list):
            for index in data:
                if not isinstance(index, str):
                    return False
            return True

        return False

    def ingest(self, data: str | list[str]) -> None:
        if not self.validate(data):
            raise ValueError()

        if isinstance(data, str):
            self.storage.append(data)

        elif isinstance(data, list):
            for index in data:
                self.storage.append(index)


class LogProcessor(DataProcessor):

    def validate(self, data: Any) -> bool:
        if isinstance(data, dict):
            for keys, values in data.items():
                if not isinstance(keys, str) or not isinstance(values, str):
                    return False
            return True

        elif isinstance(data, list):
            for index in data:
                if not isinstance(index, dict):
                    return False

                for keys, values in index.items():
                    if (
                        not isinstance(keys, str)
                        or not isinstance(values, str)
                    ):
                        return False

            return True

        return False

    def ingest(self, data: dict[str, str] | list[dict[str, str]]) -> None:
        if not self.validate(data):
            raise ValueError()

        if isinstance(data, dict):
            self.storage.append(str(data))

        elif isinstance(data, list):
            for index in data:
                self.storage.append(str(index))


if __name__ == "__main__":

    numeric = NumericProcessor()
    text = TextProcessor()
    log = LogProcessor()

    print("=== NumericProcessor Validation ===")
    print(numeric.validate(10))
    print(numeric.validate(3.14))
    print(numeric.validate([1, 2, 3.5]))
    print(numeric.validate(True))
    print(numeric.validate(["hello", 10]))

    print("\n=== TextProcessor Validation ===")
    print(text.validate("Hello World"))
    print(text.validate(["Hello", "Python"]))
    print(text.validate(123))
    print(text.validate(["Hello", 123]))

    print("\n=== LogProcessor Validation ===")
    print(log.validate({"level": "INFO", "message": "Started"}))

    print(log.validate([
        {"level": "INFO"},
        {"level": "ERROR"}
    ]))
    print(log.validate({"level": 123}))
    print(log.validate(["invalid"]))

    print("\n=== Invalid Ingestion Tests ===")

    try:
        numeric.ingest("not a number")
    except ValueError:
        print("NumericProcessor raised ValueError")

    print("\n=== Ingesting Data ===")

    numeric.ingest(10)
    numeric.ingest(20.5)
    numeric.ingest([30, 40, 50])

    text.ingest("Hello")
    text.ingest("Python")
    text.ingest(["Object-Oriented", "Programming"])

    log.ingest({"level": "INFO", "message": "Application started"})
    log.ingest([
        {"level": "WARNING", "message": "Low memory"},
        {"level": "ERROR", "message": "File not found"}
    ])

    print("\n=== NumericProcessor Output ===")
    while numeric.storage:
        print(numeric.output())

    print("\n=== TextProcessor Output ===")
    while text.storage:
        print(text.output())

    print("\n=== LogProcessor Output ===")
    while log.storage:
        print(log.output())
