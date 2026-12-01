from typing import Any, Protocol
from abc import ABC, abstractmethod


class DataProcessor(ABC):

    def __init__(self) -> None:
        self.storage: list[str] = []
        self.rank: int = -1
        self.total_count: int = 0
        self.remaining: int = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    def output(self) -> tuple[int, str]:
        self.rank += 1
        self.last_item: str = self.storage.pop(0)
        self.remaining -= 1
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
            self.total_count += 1
            self.remaining += 1

        elif isinstance(data, list):
            for index in data:
                self.storage.append(str(index))
                self.total_count += 1
                self.remaining += 1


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
            self.total_count += 1
            self.remaining += 1

        elif isinstance(data, list):
            for index in data:
                self.storage.append(index)
                self.total_count += 1
                self.remaining += 1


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
            self.storage.append(f"{data['log_level']}: {data['log_message']}")
            self.total_count += 1
            self.remaining += 1

        elif isinstance(data, list):
            for index in data:
                self.storage.append(
                    f"{index['log_level']}: {index['log_message']}"
                )
                self.total_count += 1
                self.remaining += 1


class DataStream:

    def __init__(self) -> None:
        self.processors_list: list[DataProcessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self.processors_list.append(proc)

    def process_stream(self, stream: list[Any]) -> None:
        self.stream = stream
        for index in self.stream:
            self.clean: bool = False
            for index2 in self.processors_list:
                if (index2.validate(index)):
                    index2.ingest(index)
                    self.clean = True
            if (not self.clean):
                print(f"DataStream error - Can’t"
                      f"process element in stream: {index}")

        if (len(self.processors_list) == 0):
            print("No processor found, no data")

    def print_processors_stats(self) -> None:
        for index in self.processors_list:
            if (isinstance(index, NumericProcessor)):
                print(f"Numeric Processor: total {index.total_count}"
                      f" items processed, remaining"
                      f" {index.remaining} on processor")
            elif (isinstance(index, TextProcessor)):
                print(f"Text Processor: total {index.total_count}"
                      f" items processed, remaining"
                      f" {index.remaining} on processor")
            else:
                print(f"Log Processor: total {index.total_count}"
                      f" items processed, remaining"
                      f" {index.remaining} on processor")

    def output_pipeline(self, nb: int, plugin: ExportPlugin) -> None:
        for index in self.processors_list:
            self.plugin_list: list[tuple[int, str]] = []
            for index2 in range(nb):
                self.plugin_list.append(index.output())
            plugin.process_output(self.plugin_list)


class ExportPlugin(Protocol):

    def process_output(self, data: list[tuple[int, str]]) -> None:
        ...


class CSV:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        strings = [strg[1] for strg in data]
        csv = ",".join(strings)
        print("CSV Output:")
        print(csv)


class JSON:
    def process_output(self, data: list[tuple[int, str]]) -> None:
        values = [f"{strg[1]}" for strg in data]
        keys = [f"item_{strg[0]}" for strg in data]
        for index in range(len(values)):
            values[index] = f'"{values[index]}"'
            keys[index] = f'"{keys[index]}"'
        json = {keys[index]: values[index] for index in range(len(keys))}
        pairs = [f"{key}: {value}" for key, value in json.items()]
        print("JSON Output:")
        print("{" + ", ".join(pairs) + "}")


if __name__ == "__main__":
    d3 = DataStream()
    Numeric = NumericProcessor()
    Text = TextProcessor()
    Log = LogProcessor()
    d3.register_processor(Numeric)
    d3.register_processor(Text)
    d3.register_processor(Log)

    d3.process_stream([
        [1, 2, 3, 4],
        "a",
        ["b", "c", "d"],
        [
            {"log_level": "INFO", "log_message": "start"},
            {"log_level": "ERROR", "log_message": "crash"},
            {"log_level": "WARNING", "log_message": "slow"},
        ],
        True,
        {"log_level": "DEBUG", "log_message": "ok"},
    ])
    d3.print_processors_stats()

    d3.output_pipeline(2, CSV())
    d3.print_processors_stats()

    d3.output_pipeline(2, JSON())
    d3.print_processors_stats()
