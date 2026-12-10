# Sales Data Lake

Mały projekt wsadowy, który zamienia plik CSV z danymi sprzedaży w raport dzienny. Python uruchamia pipeline, PySpark przetwarza dane, a Azure Data Lake Storage Gen2 może przechowywać pliki wejściowe i wyniki. Ten sam pipeline działa na lokalnym systemie plików i w Azure Databricks.

```text
CSV → Bronze (surowe dane) → Silver (walidacja) → Gold (raport dzienny)
                                     ↓
                               odrzucone wiersze
```

| Warstwa | Ścieżka w jeziorze | Co zawiera |
| --- | --- | --- |
| Bronze | `bronze/sales/` | Wiersze z CSV zapisane jako Parquet. Kolumny mają typ tekstowy, a powtórzenia są zachowane. |
| Silver | `silver/sales/` | Oczyszczone rekordy z typami daty, liczby całkowitej i kwoty dziesiętnej oraz obliczonym przychodem. |
| Silver | `silver/rejected_sales/` | Odrzucone rekordy w postaci wejściowej z powodem odrzucenia. |
| Gold | `gold/daily_sales/` | Liczba transakcji, liczba sztuk i przychód według dnia i kategorii. Dane są partycjonowane po dacie. |

Pipeline łączy **ELT** i **ETL**. Najpierw ładuje dane do Bronze przed czyszczeniem. Potem odczytuje Bronze, przekształca dane i zapisuje je w Silver. Gold agreguje dane zapisane w Silver. Parquet przechowuje schemat i pozwala Sparkowi czytać potrzebne kolumny. Partycje typu `sale_date=2026-01-10` pozwalają pominąć pozostałe dni przy filtrowaniu raportu po dacie.

## Uruchomienie lokalne

Wymagania to Python 3.10+ oraz Java 17 lub 21. Na Windows użyj terminala Ubuntu w WSL. Jeśli brakuje tam Javy lub modułu `venv`, zainstaluj je poleceniem `sudo apt update && sudo apt install openjdk-17-jre-headless python3-venv`. Poniższe polecenia wykonaj w katalogu projektu. [Dokumentacja PySpark](https://spark.apache.org/docs/4.1.3/api/python/getting_started/install.html)

```bash
python3 -m venv .venv-linux
source .venv-linux/bin/activate
python -m pip install -r requirements.txt
python pipeline.py
```

Domyślne wejście to `data/sales.csv`, a wyniki trafiają do `lake/`. Żeby wskazać inny plik lub katalog wynikowy, użyj `python pipeline.py --source data/sales.csv --lake-root lake/demo`.

Oczekiwany raport dla dołączonej próbki:

| Data | Kategoria | Transakcje | Sztuki | Przychód (PLN) |
| --- | --- | ---: | ---: | ---: |
| 2026-01-10 | books | 2 | 3 | 120,00 |
| 2026-01-10 | electronics | 1 | 1 | 199,99 |
| 2026-01-11 | books | 1 | 3 | 60,00 |
| 2026-01-11 | electronics | 2 | 3 | 220,25 |

Próbka daje 9 wierszy w Bronze, 6 poprawnych i 2 odrzucone w Silver oraz 4 wiersze w Gold. W Silver odpadają identyczne duplikaty. Gdy kilka różnych poprawnych wierszy ma ten sam identyfikator sprzedaży, wszystkie trafiają do odrzuconych. CSV powinien mieć taki sam nagłówek jak próbka, datę w formacie `YYYY-MM-DD` i kropkę jako separator dziesiętny.

Każde uruchomienie przelicza cały plik i nadpisuje cztery katalogi wynikowe. Ponowne uruchomienie z tym samym wejściem odtwarza te same wyniki. Używaj osobnego katalogu wyjściowego i uruchamiaj po jednym zadaniu na katalog. Po przerwaniu zapisu uruchom pipeline ponownie, żeby odtworzyć wszystkie warstwy.

## Uruchomienie w Azure

1. Utwórz konto Azure Storage z włączonym **Hierarchical namespace** (ADLS Gen2) i kontener `sales`. W obszarze roboczym Azure Databricks z włączonym Unity Catalog utwórz Access Connector z tożsamością zarządzaną. Nadaj tej tożsamości rolę **Storage Blob Data Contributor** dla kontenera. Zarejestruj tożsamość jako storage credential i dodaj zapisywalną external location o adresie `abfss://sales@<konto>.dfs.core.windows.net/`. Jeżeli kreator włącza obsługę zdarzeń plikowych, wyłącz ją na potrzeby tego projektu. [Połączenie ADLS Gen2 z Unity Catalog](https://learn.microsoft.com/en-us/azure/databricks/getting-started/starter-journey/access-your-data/cloud-object-storage/azure)
2. Utwórz external volume `sales_demo` w swoim katalogu i schemacie Unity Catalog, wskazując podkatalog `abfss://sales@<konto>.dfs.core.windows.net/sales-demo`. Użytkownik uruchamiający notebook potrzebuje `USE CATALOG`, `USE SCHEMA`, `READ VOLUME` i `WRITE VOLUME`. W woluminie utwórz katalog `incoming` i prześlij do niego `data/sales.csv`. [Tworzenie woluminów](https://learn.microsoft.com/en-us/azure/databricks/volumes/utility-commands)
3. Dodaj `pipeline.py` jako plik w obszarze roboczym Databricks. W tym samym folderze utwórz notebook Python i podłącz go do środowiska obliczeniowego obsługującego Unity Catalog, np. Databricks Runtime 17.3 LTS. Uruchom poniższą komórkę po wpisaniu własnych nazw katalogu i schematu. [Importowanie modułów z obszaru roboczego](https://learn.microsoft.com/en-us/azure/databricks/files/workspace-modules)

```python
from pipeline import run_pipeline

volume = "/Volumes/twoj_katalog/twoj_schemat/sales_demo"
report = run_pipeline(spark, f"{volume}/incoming/sales.csv", f"{volume}/lake")
display(report.orderBy("sale_date", "category"))
```

Oczekiwany raport jest taki sam jak lokalnie. Dane znajdziesz w podkatalogu `lake/` woluminu, fizycznie w kontenerze ADLS Gen2.
