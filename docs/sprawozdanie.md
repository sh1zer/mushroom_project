# Sprawozdanie - projekt Big Data

**Temat:** Czy da się rozpoznać, że grzyb jest trujący? Klasyfikacja grzybów w Apache Spark z danymi przesyłanymi przez Apache Kafka

**Dane:** Secondary Mushroom Dataset z UCI Machine Learning Repository (id 848) [1]

Kod projektu jest w katalogu `mushroom_project`, a instrukcja uruchomienia w `README.md`.

---

## 1. Cel projektu i założenia

### 1.1. Cel

W Polsce co roku zdarzają się zatrucia grzybami, a wiele osób ocenia grzyby "na oko" (kolor, pierścień, kształt). 
Chcieliśmy sprawdzić, czy model uczenia maszynowego potrafi na podstawie takich prostych cech odróżnić grzyby jadalne 
od trujących. Drugim celem było zbudowanie małego systemu Big Data, w którym obserwacje grzybów przychodzą jako strumień 
przez Kafkę, a Spark na bieżąco je ocenia.

### 1.2. Tezy

- **H1:** Modele będą bardzo dokładne (> 95%) dla gatunków, które były w danych treningowych, ale dla nowych gatunków 
ich jakość mocno spadnie.
- **H2:** Nie ma jednej prostej reguły (np. "biały grzyb jest jadalny"), która pozwala bezpiecznie uznać grzyb za 
jadalny.
- **H3:** Obniżając próg decyzyjny, da się wyłapać wszystkie trujące grzyby i nadal rozpoznawać większość jadalnych. 
Uznanie jadalnego grzyba za trujący kosztuje najwyżej wyrzucony grzyb, a odwrotny błąd może skończyć się zatruciem, 
więc wolimy mieć więcej fałszywych alarmów niż wyższą trafność.

### 1.3. Wykorzystane metody i narzędzia

- **EDA** w Jupyterze (`notebooks/01_eda.ipynb`): pandas, wykresy seaborn, test χ² i test U Manna-Whitneya (scipy). 
- **ETL** w Apache Spark (`etl.py`): wczytanie CSV, czyszczenie, zapis do Parquet.
- **Szukanie zależności** w Spark (`analysis.py`): test χ² z współczynnikiem V Craméra, reguły asocjacyjne FP-Growth.
- **Uczenie maszynowe** w Spark MLlib (`train.py`): 4 modele, strojenie z walidacją krzyżową.
- **Strumień**: Apache Kafka + Spark Structured Streaming (`producer.py`, `stream_job.py`).
- **Backend i frontend**: FastAPI (`src/mushroom/web/backend.py`) i prosta strona HTML/JS (`frontend/`).
- **Środowisko**: PyCharm, Docker Compose (Kafka, Spark master i worker, backend).

---

## 2. Dobór danych

### 2.1. Skąd

Secondary Mushroom Dataset [1] to nowsza wersja zbioru "Mushroom". Stary zbiór był zbyt mały, żeby dawać sensowne wyniki.

Zbiór przygotował Dennis Wagner (2020) na podstawie atlasu "Mushrooms & Toadstools" Patricka Hardina [5]. Udostępniony jest na licencji CC BY 4.0.

Skrypt `etl.py` sam pobiera dane z UCI, jeśli nie ma ich jeszcze na dysku. Można je też pobrać biblioteką `ucimlrepo`:

```python
from ucimlrepo import fetch_ucirepo
secondary_mushroom = fetch_ucirepo(id=848)
```

### 2.2. Struktura i format

Korzystamy z pliku `secondary_data.csv` (CSV, separator `;`) i jego opisu w `secondary_data_meta.txt`. Plik ma 61 069 wierszy, każdy to jeden "grzyb": klasa (`e` jadalny, `p` trujący), 3 cechy liczbowe (średnica kapelusza, wysokość i szerokość trzonu) i 17 cech kategorycznych zapisanych jednoliterowymi kodami (kształt, kolor i powierzchnia kapelusza, blaszki, trzon, pierścień, siedlisko, pora roku itd.).

Wszystkie cechy (w kodzie nazwy z `-` zamieniamy na `_`):

| Cecha | Typ | Co oznacza | Liczba wartości | Braki |
|---|---|---|---|---|
| `cap_diameter` | liczbowa | średnica kapelusza [cm] | - | 0% |
| `cap_shape` | kategoryczna | kształt kapelusza (dzwonkowaty, stożkowaty, wypukły, płaski...) | 7 | 0% |
| `cap_surface` | kategoryczna | powierzchnia kapelusza (włóknista, łuskowata, gładka, lepka...) | 11 | 23,1% |
| `cap_color` | kategoryczna | kolor kapelusza | 12 | 0% |
| `does_bruise_or_bleed` | kategoryczna | czy siniaczeje albo "krwawi" po uszkodzeniu | 2 | 0% |
| `gill_attachment` | kategoryczna | przyrośnięcie blaszek (wolne, zbiegające, pory...) | 7 | 16,2% |
| `gill_spacing` | kategoryczna | rozstaw blaszek (gęste, rzadkie, brak) | 3 | 41,0% |
| `gill_color` | kategoryczna | kolor blaszek | 12 | 0% |
| `stem_height` | liczbowa | wysokość trzonu [cm] | - | 0% |
| `stem_width` | liczbowa | szerokość trzonu [mm] | - | 0% |
| `stem_root` | kategoryczna | podstawa trzonu (bulwiasta, maczugowata, korzeniasta...) | 5 | 84,4% |
| `stem_surface` | kategoryczna | powierzchnia trzonu | 8 | 62,4% |
| `stem_color` | kategoryczna | kolor trzonu | 13 | 0% |
| `veil_type` | kategoryczna | rodzaj osłony (częściowa, całkowita) | 1 | 94,8% |
| `veil_color` | kategoryczna | kolor osłony | 6 | 87,9% |
| `has_ring` | kategoryczna | czy ma pierścień | 2 | 0% |
| `ring_type` | kategoryczna | rodzaj pierścienia (zwisający, strefowy, pochwiasty...) | 8 | 4,0% |
| `spore_print_color` | kategoryczna | kolor wysypu zarodników | 7 | 89,6% |
| `habitat` | kategoryczna | siedlisko (las, łąka, ścieżki, miasto...) | 8 | 0% |
| `season` | kategoryczna | pora roku | 4 | 0% |

Cechy liczbowe (cały zbiór):

| Cecha | Średnia | Mediana | Min | Max |
|---|---|---|---|---|
| `cap_diameter` [cm] | 6,73 | 5,86 | 0,38 | 62,34 |
| `stem_height` [cm] | 6,58 | 5,95 | 0,00 | 33,92 |
| `stem_width` [mm] | 12,15 | 10,19 | 0,00 | 103,91 |

### 2.3. Charakter danych

- Ilościowo: 61 069 rekordów i 21 kolumn (ok. 3 MB). Trujących jest 33 888 (55,5%), jadalnych 27 181 (44,5%), więc klasy są w miarę zbalansowane.
- Jakościowo: 3 cechy są liczbowe, 17 kategorycznych. W danych jest 146 duplikatów, a 9 cech ma braki (od 4% do 95% wartości).
- Grzyby "o nieznanej jadalności" autorzy zbioru wliczyli do trujących.

### 2.4. Dane pierwotne czy wtórne

To dane wtórne. Według opisu zbioru na UCI [1] autorzy przepisali opisy 173 gatunków z atlasu grzybów, a potem wygenerowali z nich `secondary_data.csv`: dla każdego gatunku wylosowali 353 grzyby.

Wiersze w pliku są ułożone gatunkami, po 353 pod rząd: w każdym bloku 353 wierszy jest tylko jedna klasa, a rekordy w bloku są do siebie dużo bardziej podobne niż rekordy z różnych bloków. Dzięki temu dla każdego wiersza wiemy, z jakiego gatunku pochodzi, i możemy testować modele na gatunkach, których nie widziały (punkt 3.5).

### 2.5. Dynamika zmian

Sam zbiór jest statyczny (pobrany raz). W prawdziwym systemie dane treningowe zmieniałyby się rzadko, natomiast zgłoszenia znalezionych grzybów przychodziłyby cały czas, najwięcej latem i jesienią. Dlatego trening robimy wsadowo, a nowe zgłoszenia oceniamy w strumieniu.

### 2.6. Strumień danych przez Kafkę

Nie mamy prawdziwych zgłoszeń, więc je symulujemy:

```
producer.py / formularz na stronie
        │
        ▼
Kafka: mushroom-observations
        │
        ▼
Spark Structured Streaming (stream_job.py) + zapisany model
        │                                  │
        ▼                                  ▼
Kafka: mushroom-predictions        konsola: liczba decyzji na minutę
        │
        ▼
FastAPI ──► strona WWW
```

1. `producer.py` losuje wiersze z `secondary_data.csv` i wysyła je do tematu `mushroom-observations` jako JSON (identyfikator, prawdziwa klasa i 20 cech).
2. `stream_job.py` czyta ten temat w Spark Structured Streaming, czyści dane tą samą funkcją co ETL, liczy prawdopodobieństwo, że grzyb jest trujący, i zapisuje wynik do tematu `mushroom-predictions`. Dodatkowo co minutę wypisuje, ile było decyzji "nie jeść" i "prawdopodobnie jadalny" (okno czasowe).
3. Backend w FastAPI czyta `mushroom-predictions` i pokazuje ostatnie wyniki na stronie. Na stronie jest też formularz, którym można wysłać własny grzyb; trafia on do Kafki, przechodzi przez Sparka i wynik wraca na stronę (szczegóły w punkcie 3.6).

Kafka działa w Dockerze w trybie KRaft (bez ZooKeepera), z jednym brokerem.

---

## 3. Ekstrakcja i analiza danych

### 3.1. Eksploracyjna analiza danych (EDA)

EDA zrobiliśmy w notatniku `notebooks/01_eda.ipynb` (pandas, seaborn, scipy), na surowym pliku CSV. Wykresy zapisują się do `reports/figures`.

**Klasy.** Trujących jest 33 888, jadalnych 27 181. Klasy są w miarę zbalansowane, więc nie trzeba ich ważyć ani próbkować. Ważniejsze od trafności jest dla nas to, jaki procent trujących model wyłapuje.

![Liczność klas](../reports/figures/01_class_balance.png)

**Braki danych.** Braki ma 9 cech kategorycznych. W `veil_type`, `spore_print_color`, `veil_color` i `stem_root` brakuje ponad 80% wartości.

![Udział braków](../reports/figures/02_missing_share.png)

Test χ² niezależności pokazał, że to, czy wartość jest brakująca, zależy od klasy (p < 10⁻¹⁵ dla 7 z 9 cech). Np. gdy brakuje `gill_attachment`, trujących jest 64%, a gdy wartość jest podana, 54%. Wszystkie grzyby z dokładnie 2 brakującymi cechami są trujące. Braki niosą więc informację o klasie i nie można ich usunąć.

![Braki a klasa](../reports/figures/03_missing_count.png)

**Wymiary.** Rozkłady są prawoskośne, więc zamiast testu t użyliśmy testu U Manna-Whitneya. Grzyby trujące są średnio mniejsze:

| Cecha | Mediana: trujące | Mediana: jadalne | Wielkość efektu (korelacja rangowa r) |
|---|---|---|---|
| średnica kapelusza [cm] | 4,98 | 6,71 | 0,23 |
| wysokość trzonu [cm] | 5,63 | 6,24 | 0,15 |
| szerokość trzonu [mm] | 7,66 | 12,59 | 0,27 |

Wszystkie różnice są istotne (p ≈ 0), ale efekt jest mały i rozkłady bardzo na siebie nachodzą, więc same wymiary nie wystarczą.

![Rozkłady wymiarów](../reports/figures/04_numeric_kde.png)

**Proste reguły.** Sprawdziliśmy każdą wartość każdej cechy. Żadna wartość, która występuje w co najmniej 1% grzybów, nie daje nawet 80% jadalnych (najlepszy jest płowy kapelusz z 79%). Za to niektóre wartości zawsze oznaczają grzyb trujący, np. pierścień strefowy.

![Profile kategorii](../reports/figures/05_category_profiles.png)

**Gatunki.** Podzieliliśmy plik na bloki po 353 wiersze. Wyszło 173 bloki, każdy ma tylko jedną klasę, a wymiary grzybów w bloku są kilka razy mniej rozrzucone niż między blokami (np. średnica kapelusza: odchylenie 0,92 cm w bloku i 5,16 cm między blokami). Bloki to więc gatunki, a losowy podział wierszy wrzuci ten sam gatunek i do treningu, i do testu.

Decyzje dla ETL wynikające z EDA:

- braki zależą od klasy, więc ich nie usuwamy, tylko zamieniamy na osobną wartość `missing`,
- wiersze są ułożone gatunkami, więc dopisujemy do każdego wiersza numer gatunku,
- usuwamy 146 duplikatów.

### 3.2. Czyszczenie i przekształcenie danych (ETL)

Skrypt ETL (`src/mushroom/batch/etl.py`) w Sparku:

1. wczytuje plik CSV i zamienia nazwy kolumn na `snake_case` (`cap-diameter` → `cap_diameter`),
2. numeruje wiersze (`zipWithIndex`) i liczy numer gatunku jako `numer_wiersza / 353`,
3. zamienia wymiary na liczby, ujednolica kody i wpisuje `missing` w miejsce braków,
4. dodaje kolumnę `label` (1 = trujący) i usuwa duplikaty,
5. zapisuje wynik do `data/processed/mushrooms.parquet` (podział na katalogi wg klasy).

Po ETL zostaje 60 923 rekordów.

### 3.3. Szukanie ukrytych zależności

Skrypt `src/mushroom/batch/analysis.py` (Spark) zapisuje wyniki do `reports/analysis.json`, a wykresy są w notatniku `02_wyniki.ipynb`.

**Test χ² i V Craméra.** Każda z 17 cech kategorycznych jest statystycznie powiązana z klasą, ale związek jest słaby. Najsilniejsze cechy to kolor trzonu (V = 0,27), powierzchnia trzonu (0,25) i kolor kapelusza (0,24), a najsłabsza to siniaczenie (0,02).

![V Craméra](../reports/figures/06_cramers_v.png)

**Reguły asocjacyjne FP-Growth.** Każdy grzyb traktujemy jak "koszyk" z elementami typu `kolor_kapelusza=brązowy` i `class=p`. FP-Growth (minimalne wsparcie 3%, ufność 90%) znalazł 6 reguł, które w 100% wskazują grzyb trujący, np. `ring_type=z` (pierścień strefowy) albo `cap_shape=b ∧ has_ring=t` (dzwonkowaty kapelusz z pierścieniem). Dla grzybów jadalnych znalazł tylko 3 reguły, a najlepsza ma ufność 96,3%, czyli co 27. grzyb spełniający tę regułę i tak jest trujący. Łatwiej więc znaleźć sygnały ostrzegawcze niż potwierdzić, że grzyb jest bezpieczny (H2).

**Redukcja cech.** Sprawdziliśmy, co się stanie, gdy wyrzucimy cechy z V Craméra < 0,1: `has_ring` (0,06), `veil_type` (0,05) i `does_bruise_or_bleed` (0,02). Analiza w Sparku przyspieszyła z ok. 45 s do ok. 15 s, a FP-Growth nadal znalazł najważniejsze reguły (np. `ring_type=z`). Na modelach efekt jest mieszany: las losowy na nowych gatunkach wypadł trochę lepiej (AUC 0,615 zamiast 0,595), regresja logistyczna i drzewo trochę gorzej, a na znanych gatunkach różnice są pomijalne. Model w strumieniu dalej używa wszystkich cech, bo poprawa jest mała (AUC lasu wzrosło o 0,02), a dla innych modeli wynik się pogorszył.

![Redukcja cech](../reports/figures/08_feature_reduction_comparison.png)

### 3.4. Skrypty ETL i formaty danych

| Skrypt | Wejście | Wyjście |
|---|---|---|
| `etl.py` | CSV (pobierany z UCI, jeśli go nie ma) | Parquet |
| `analysis.py` | Parquet | wyniki analizy (JSON) |
| `train.py` | Parquet | zapisany model Spark ML + metryki (JSON) |
| `stream_job.py` | Kafka (JSON) | Kafka (JSON) |

Kod jest w `src/mushroom/`: zadania wsadowe Sparka w `batch/` (`etl.py`, `analysis.py`, `train.py`), strumień w `stream/` (`producer.py`, `stream_job.py`), backend w `web/`, a ustawienia i wspólne funkcje w `config.py` i `common.py`.

Wybraliśmy Parquet, bo jest kolumnowy, skompresowany i ma zapisany schemat (typy kolumn). Wszystkie zadania uruchamiamy w klastrze Spark (master + worker w Dockerze) poleceniem `spark-submit`, np. `.\run.ps1 etl`.

### 3.5. Uczenie maszynowe w Spark

**Przygotowanie cech.** Używamy `Pipeline` ze Spark MLlib: `StringIndexer` zamienia kody na liczby, `OneHotEncoder` robi z nich kolumny 0/1, a `VectorAssembler` łączy je z trzema wymiarami w jeden wektor. Ustawienie `handleInvalid="keep"` sprawia, że nieznana wartość (np. z formularza) nie przerywa działania programu.

**Modele.** Porównaliśmy 4 klasyfikatory ze Spark MLlib:

| Model | Hiperparametry |
|---|---|
| Regresja logistyczna | `maxIter=100` |
| Drzewo decyzyjne | `maxDepth=12` |
| Las losowy | `numTrees=100`, `maxDepth=12` (wybrane walidacją krzyżową) |
| GBT (gradient boosting) | `maxIter=50`, `maxDepth=6` |

**Dwa sposoby testowania.** Dzięki numerowi gatunku (punkt 2.4) testujemy modele na dwa sposoby:

1. **losowy podział wierszy 80/20** (48 872 / 12 051 rekordów) - zwykłe podejście, ale te same gatunki są wtedy i w treningu, i w teście,
2. **podział po gatunkach** - 36 gatunków (20 trujących i 16 jadalnych, razem 12 708 rekordów) odkładamy na test i model w ogóle ich nie widzi w treningu. Uczymy się na pozostałych 137 gatunkach.

Wyniki (accuracy, AUC):

| Model | Losowy podział: accuracy | AUC | Nowe gatunki: accuracy | AUC |
|---|---|---|---|---|
| Regresja logistyczna | 86,5% | 0,939 | 55,5% | **0,600** |
| Drzewo decyzyjne | 91,6% | 0,981 | 45,3% | 0,427 |
| Las losowy | 99,0% | **0,9997** | **58,0%** | 0,595 |
| GBT | **99,1%** | **0,9997** | 52,0% | 0,471 |

Model, który zawsze mówi "trujący", miałby na zbiorze nowych gatunków 55,6%.

![Porównanie modeli](../reports/figures/07_model_comparison.png)

Przy losowym podziale las losowy i GBT są prawie idealne. Przy nowych gatunkach tylko las losowy i regresja logistyczna są trochę lepsze od zgadywania, a drzewo decyzyjne i GBT wypadają nawet gorzej (AUC poniżej 0,5). Modele uczą się więc rozpoznawać gatunki, które już znają, i nie przenoszą tej wiedzy na nowe (H1).

**Strojenie hiperparametrów.** Las losowy stroiliśmy `CrossValidator`em na siatce: liczba drzew {50, 100} × głębokość {8, 12}. Walidacja ma 4 foldy ułożone po gatunkach (`foldCol="fold"`: gatunki są ustawione w losowej kolejności osobno dla każdej klasy, a fold to pozycja gatunku modulo 4), więc każdy gatunek jest w całości w jednym foldzie. Dla każdego ustawienia model uczy się na 3 foldach i liczy AUC na czwartym, 4 razy, a wynik to średnia. Razem 4 ustawienia × 4 foldy = 16 treningów. Strojenie działa tylko na 137 gatunkach treningowych, więc gatunki testowe nie wpływają na wybór parametrów.

| Liczba drzew | Głębokość | Średnie AUC w walidacji krzyżowej |
|---|---|---|
| 50 | 8 | 0,648 |
| 50 | 12 | 0,641 |
| 100 | 8 | 0,652 |
| **100** | **12** | **0,657** |

Wszystkie 4 ustawienia dały AUC 0,64-0,66, więc różnice są niewielkie. Przy każdym ustawieniu z cech jednych gatunków słabo da się przewidzieć jadalność innych. Najlepsze okazało się 100 drzew i głębokość 12, i te wartości wpisaliśmy ręcznie do `models()` w `train.py`. Pozostałych modeli nie stroiliśmy.

**Jak wybraliśmy model.** Najważniejsze było dla nas, żeby model jak najrzadziej uznawał trujący grzyb za jadalny, i to na gatunkach, których nie zna, bo z takimi spotka się w praktyce. Porównanie przy progu 0,5:

| Model | Nowe gatunki: trujące uznane za jadalne (z 7 060) | Nowe gatunki: czułość | Znane gatunki: accuracy | Czas uczenia |
|---|---|---|---|---|
| Regresja logistyczna | 2 732 | 61,3% | 86,5% | 31 s |
| Drzewo decyzyjne | 3 328 | 52,9% | 91,6% | 19 s |
| **Las losowy** | **1 916** | **72,9%** | 99,0% | 35 s |
| GBT | 2 852 | 59,6% | 99,1% | 63 s |

Wybraliśmy las losowy, bo:

1. na nowych gatunkach przepuszcza najmniej trujących grzybów (o ok. 800 mniej niż następny model) i ma najwyższą trafność,
2. na znanych gatunkach prawie dorównuje GBT (99,0% wobec 99,1%),
3. uczy się prawie 2 razy szybciej niż GBT.

Regresja logistyczna ma podobne AUC na nowych gatunkach (0,600 wobec 0,595), ale przy progu 0,5 przepuszcza dużo więcej trujących, a na znanych gatunkach jest wyraźnie słabsza.

**Macierz pomyłek.** Dla wybranego lasu losowego, w dwóch wariantach testu i przy dwóch progach (wiersze: prawdziwa klasa, kolumny: decyzja modelu). Liczby wynikają z czułości, swoistości i liczebności klas zapisanych przez `train.py` w `reports/metrics.json`.

Znane gatunki (losowy podział, 12 051 grzybów):

| Próg 0,5 | Model: trujący | Model: jadalny |
|---|---|---|
| **Naprawdę trujący (6 741)** | 6 670 | 71 |
| **Naprawdę jadalny (5 310)** | 49 | 5 261 |

| Próg 0,3 | Model: trujący | Model: jadalny |
|---|---|---|
| **Naprawdę trujący (6 741)** | 6 741 | **0** |
| **Naprawdę jadalny (5 310)** | 879 | 4 431 |

Nowe gatunki (podział po gatunkach, 12 708 grzybów):

| Próg 0,5 | Model: trujący | Model: jadalny |
|---|---|---|
| **Naprawdę trujący (7 060)** | 5 144 | 1 916 |
| **Naprawdę jadalny (5 648)** | 3 420 | 2 228 |

| Próg 0,3 | Model: trujący | Model: jadalny |
|---|---|---|
| **Naprawdę trujący (7 060)** | 6 514 | 546 |
| **Naprawdę jadalny (5 648)** | 5 628 | 20 |

Na znanych gatunkach błędy są nieliczne, a obniżenie progu przenosi je w całości do "fałszywych alarmów" (jadalny uznany za trujący). Na nowych gatunkach model myli się w obie strony, a przy progu 0,3 prawie każdy grzyb dostaje decyzję "nie jeść".

**Próg bezpieczeństwa (H3).** Domyślnie model mówi "trujący", gdy prawdopodobieństwo jest ≥ 0,5, czyli maksymalizuje trafność i traktuje oba błędy tak samo. Dla grzybów to zły wybór: jadalny grzyb uznany za trujący najwyżej trafi do kosza, a trujący uznany za jadalny może kogoś otruć. Dlatego w strumieniu obniżyliśmy próg do 0,3 (`SAFETY_THRESHOLD` w `config.py`), godząc się na więcej fałszywych alarmów. Poniżej czułość (jaki procent trujących wyłapujemy) i swoistość (jaki procent jadalnych rozpoznajemy):

| Zbiór testowy | Próg | Czułość (trujące) | Swoistość (jadalne) | Trujące uznane za jadalne |
|---|---|---|---|---|
| znane gatunki | 0,5 | 98,9% | 99,1% | 71 |
| znane gatunki | **0,3** | **100%** | 83,5% | **0** |
| nowe gatunki | 0,5 | 72,9% | 39,5% | 1 916 z 7 060 |
| nowe gatunki | **0,3** | 92,3% | 0,35% | 546 z 7 060 |

![Próg bezpieczeństwa](../reports/figures/09_threshold.png)

Próg 0,3 to najwyższy próg, przy którym na znanych gatunkach model nie przepuszcza ani jednego trującego grzyba, a nadal rozpoznaje 83% jadalnych. Na nowych gatunkach model przy tym samym progu przepuszcza 8% trujących i uznaje za trujące prawie wszystkie jadalne. Żeby wyłapać wszystkie trujące grzyby z nowych gatunków, trzeba zejść do progu 0,1, ale wtedy model uznaje za trujące po prostu wszystko.

Na koniec las losowy jest uczony na wszystkich 60 923 rekordach i zapisywany do `models/best_model`, skąd wczytuje go zadanie strumieniowe.

### 3.6. Backend i strona WWW

Backend (`src/mushroom/web/backend.py`) to aplikacja FastAPI uruchamiana w osobnym kontenerze Dockera na porcie 8000. Serwuje też stronę z katalogu `frontend/` (`index.html`, `app.js`, Bootstrap), więc całość otwiera się pod `http://localhost:8000`.

Strona nie łączy się z Kafką bezpośrednio, tylko rozmawia z backendem przez HTTP:

| Endpoint | Co robi |
|---|---|
| `GET /api/schema` | zwraca listę pól formularza: etykiety po polsku i możliwe wartości każdej cechy (z `config.py`) |
| `POST /api/observations` | przyjmuje grzyba z formularza, nadaje mu `event_id` i wysyła go do tematu `mushroom-observations` |
| `GET /api/predictions` | zwraca 50 ostatnich wyników i liczniki decyzji |

Jak to działa w środku:

- **Odbieranie wyników.** Przy starcie backend uruchamia w tle wątek, który czyta temat `mushroom-predictions`. Każdy wynik trafia do kolejki 50 ostatnich (`deque(maxlen=50)`), a liczniki zliczają wszystkie zdarzenia, decyzje "nie jeść" i "prawdopodobnie jadalny" oraz liczbę trujących grzybów uznanych za jadalne (gdy znamy prawdziwą klasę, czyli dla grzybów z `producer.py`). Jak Kafka nie odpowiada, wątek próbuje znowu co 5 s.
- **Wysyłanie grzybów.** Producer Kafki tworzony jest dopiero przy pierwszym wysłaniu, więc backend uruchamia się nawet wtedy, gdy Kafka jeszcze nie wstała. Dane z formularza sprawdza model Pydantic: wymiary muszą być liczbami, a cechy kategoryczne mogą być puste (wtedy w Sparku stają się `missing`).
- **Strona.** Co 2 s pobiera `/api/predictions` i odświeża tabelę ostatnich wyników i liczniki. Po wysłaniu formularza przez maksymalnie 30 s szuka wśród wyników swojego `event_id` i pokazuje decyzję oraz prawdopodobieństwo, że grzyb jest trujący. Jak wynik nie przyjdzie, podpowiada, że pewnie nie działa zadanie strumieniowe.

Droga jednego grzyba z formularza: strona → `POST /api/observations` → Kafka `mushroom-observations` → Spark (`stream_job.py`, model + próg 0,3) → Kafka `mushroom-predictions` → wątek w backendzie → `GET /api/predictions` → strona.

---

## 4. Wnioski

### 4.1. Tezy

- **H1 - potwierdzona dla lasu losowego i GBT.** Na znanych gatunkach mają 99% trafności (regresja logistyczna i drzewo 87-92%, czyli poniżej założonych 95%). Na nowych gatunkach wszystkie modele mają 45-58% (przy 55,6% dla zgadywania).
- **H2 - potwierdzona.** Żadna pojedyncza cecha nie daje pewności, że grzyb jest jadalny. Są za to reguły, które na 100% wskazują grzyb trujący.
- **H3 - potwierdzona tylko dla znanych gatunków.** Przy progu 0,3 model wyłapuje wszystkie trujące grzyby ze znanych gatunków i nadal rozpoznaje 83% jadalnych (trafność spada z 99,0% do 92,7%). Na nowych gatunkach przy tym progu przepuszcza 8% trujących i uznaje za trujące prawie wszystkie jadalne.

### 4.2. Najważniejsze wnioski

1. **Wysoka dokładność może oszukiwać.** Gdybyśmy testowali tylko losowym podziałem, wyszłoby 99% i wniosek, że problem jest rozwiązany. Dopiero test na nowych gatunkach pokazał, że model nie radzi sobie z grzybami, których nie zna. Przy danych pogrupowanych (tu: gatunki) trzeba dzielić dane po grupach.
2. **Strojenie parametrów nie pomogło**, bo w danych brakuje informacji, która pozwalałaby ocenić nowe gatunki.
3. **System może ostrzegać, ale nie powinien "pozwalać".** Łatwo znaleźć cechy grzybów trujących, trudno potwierdzić jadalność. Niski próg zmniejsza ryzyko, ale wtedy system odrzuca też dużo jadalnych grzybów.

### 4.3. Jak to wspiera podejmowanie decyzji

- **Grzybiarz** dostaje szybkie ostrzeżenie "nie jeść". Wynik "prawdopodobnie jadalny" to tylko wskazówka i grzyb i tak trzeba pokazać grzyboznawcy.
- **Punkt konsultacyjny sanepidu** może sortować zgłoszenia według prawdopodobieństwa, że grzyb jest trujący, i sprawdzać najpierw te najgroźniejsze. Reguły z FP-Growth mogą służyć jako lista cech ostrzegawczych.
- **Osoby utrzymujące system** widzą w strumieniu, ile jest ostrzeżeń, i porównują decyzje z prawdziwą klasą. Spadek trafności oznaczałby, że pojawiają się gatunki spoza bazy i trzeba douczyć model.

### 4.4. Ograniczenia

- Dane są wygenerowane z opisów gatunków [1], a nie zmierzone na prawdziwych grzybach.
- Zbiór ma tylko 173 gatunki, a w Polsce rośnie ich kilka tysięcy, więc w praktyce większość grzybów byłaby dla modelu "nowa".
- Kafka i Spark działają na jednym komputerze w Dockerze, więc nie mierzyliśmy wydajności.

---

## 5. Źródła

1. Secondary Mushroom Dataset, UCI Machine Learning Repository. https://archive.ics.uci.edu/dataset/848/secondary+mushroom+dataset
2. Dokumentacja Apache Spark 3.5 (MLlib, Structured Streaming + Kafka). https://spark.apache.org/docs/3.5.5/
3. Dokumentacja Apache Kafka. https://kafka.apache.org/documentation/
4. Dokumentacja FastAPI. https://fastapi.tiangolo.com/
5. P. Hardin, Mushrooms & Toadstools, Zondervan, 1999 (atlas, z którego pochodzą opisy gatunków).
