#!/usr/bin/env python3

from typing import Any
from abc import ABC, abstractmethod


# définit l'interface commune de traitement
# définit les méthodes que les sous classes vont implémenter
class Dataprocessor(ABC):
    def __init__(self) -> None:
        self._queue: list[str] = []
        self._extracted: int = 0
        self._name = "Big Data"

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    # récupère la donnée la plus ancienne (index 0 d'une liste)
    # la retire et renvoie (rang, valeur_str)
    def output(self) -> tuple[int, str]:
        extracted: tuple[int, str] = (self._extracted, self._queue.pop(0))
        self._extracted += 1
        return extracted


# décrit la structure
class NumericProcessor(Dataprocessor):
    def __init__(self) -> None:
        super().__init__()
        self._name = "Numeric Processor"

    # vérifie si data correspond au type accepté par le processeur
    def validate(self, data: Any) -> bool:
        # isinstance(object, type)
        # obligée de comparer à bool car c'est un cas particulier
        # il va être lu comme int mais je n'en veux pas
        if isinstance(data, bool):
            return False
        # mtn je peux comparer :P et isinstance retourne un bool
        if isinstance(data, (int, float)):
            return True
        if isinstance(data, list):
            if not data:
                return False
            for item in data:  # pyright: ignore[reportUnknownVariableType]
                if (
                    isinstance(item, bool)
                    or not isinstance(item, (float, int))
                ):
                    return False
            return True
        return False

    # fait entrer et transforme les données valides
    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise ValueError("Improper numeric data")
        elif isinstance(data, (int, float)):
            self._queue.append(str(data))
        elif isinstance(data, list):
            for element in data:
                self._queue.append(str(element))


# traite les (listes de)str
class TextProcessor(Dataprocessor):
    def __init__(self) -> None:
        super().__init__()
        self._name = "Text Processor"

    def validate(self, data: Any) -> bool:
        if not isinstance(data, (str, list)):
            return False
        if isinstance(data, list):
            if not data:
                return False
            for item in data:
                if not isinstance(item, str):
                    return False
            return True
        return True

    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise ValueError("Improper Text data")
        elif isinstance(data, str):
            self._queue.append(data)
        elif isinstance(data, list):
            for element in data:
                self._queue.append(element)


# traite les (listes de)dictionnaires
class LogProcessor(Dataprocessor):
    def __init__(self) -> None:
        super().__init__()
        self._name = "Log Processor"

    def validate(self, data: Any) -> bool:
        if isinstance(data, list):
            if not data:
                return False
            candidates = data
        elif isinstance(data, dict):
            candidates = [data]
        else:
            return False
        for item in candidates:
            if not isinstance(item, dict):
                return False
        for k, v in item.items():
            if not isinstance(k, str) or not isinstance(v, str):
                return False
        return True

    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise ValueError("Improper Text data")
        elif isinstance(data, list):
            for dictionnary in data:
                # va mettre un deux point et un espace entre chaque val
                value = ": ".join(dictionnary.values())
                self._queue.append(value)
        else:
            value = ": ".join(data.values())
            self._queue.append(value)


class Datastream():
    def __init__(self) -> None:
        # liste de processeurs
        self.list_proc: list[Dataprocessor] = []

    def register_processor(self, proc: Dataprocessor) -> None:
        self.list_proc.append(proc)

    def process_stream(self, stream: list[Any]) -> None:
        self.stream = stream
        for x in stream:
            for proc in self.list_proc:
                if proc.validate(x):
                    proc.ingest(x)
                    break
            else:
                print("DataStream error - Can't process element in stream:", x)

    def print_processors_stats(self) -> None:
        print("== DataStream statistics ==")
        if not self.list_proc:
            print("No processor found, no data")
            return
        for proc in self.list_proc:
            total = proc._extracted + len(proc._queue)
            print(f"{proc._name}: total {total} items processed,"
                  f" remaining {len(proc._queue)} on processor")


def main() -> None:
    print("=== Code Nexus - Data Stream ===")
    print()
    print("Initialize Data Stream...")
    stream: Datastream = Datastream()
    stream.print_processors_stats()
    print()
    print("Registering Numeric Processor")
    batch = ['Hello world', [3.14, -1, 2.71],
             [{'log_level': 'WARNING',
              'log_message': 'Telnet access! Use ssh instead'},
              {'log_level': 'INFO', 'log_message': 'User wil is connected'}],
             42, ['Hi', 'five']]
    print("Send first batch of data on stream:", batch)
    print()
    stream.register_processor(NumericProcessor())
    stream.process_stream(batch)
    stream.print_processors_stats()
    print()
    print("Registering other data processors")
    print("Send the same batch again")
    stream.register_processor(TextProcessor())
    stream.register_processor(LogProcessor())
    stream.process_stream(batch)
    stream.print_processors_stats()
    print()
    print("Consume some elements from the data processors:"
          " Numeric 3, Text 2, Log 1")
    stream.list_proc[0].output()
    stream.list_proc[0].output()
    stream.list_proc[0].output()
    stream.list_proc[1].output()
    stream.list_proc[1].output()
    stream.list_proc[2].output()
    stream.print_processors_stats()


if __name__ == "__main__":
    main()
