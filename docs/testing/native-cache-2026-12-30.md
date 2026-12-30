# Welche Daten FastDup im Cache halten sollte

Messfenster vom 30. Dezember 2026, 14:53 bis 17:53 Uhr MEZ. Alle Messungen liefen auf der Test-Appliance am nativen Linux-Repository. Der [Bericht vom Morgen](native-io-2026-12-30.md) beschreibt die älteren Stände, die Versuche mit anderen Veeam-Blockgrößen und den ursprünglichen Fehler beim Löschschutz.

## Ergebnis

Auf der Test-VM ist **R64** installiert. FastDup hält häufig gebrauchte Indexseiten und bereits geprüfte Daten im Speicher. Ein großer sequenzieller Lesezugriff soll diesen Bestand möglichst wenig verdrängen. Sobald die Veeam-Worker starten, gibt FastDup einen Teil des Puffers für die Nutzdaten frei. Das Dateiformat und XFS blieben unverändert.

- **Lesen.** Dieselben 295,61 GiB mit acht übereinstimmenden SHA-256-Prüfsummen erreichten 378,5 statt 330,0 MiB/s (+14,7 % gegenüber R56). Beide Volumes zusammen verzeichneten 14,9 % weniger Lesevorgänge. Den höchsten Durchsatz im vollständigen Rücklesen hatte R63 mit 387,0 MiB/s. R64 lag 2,2 % darunter.
- **Schreiben bei vergleichbarem Datenmix.** Zwischen R57 und R63 sank die Zahl aller Gerätezugriffe von 484,8 auf 308,3 je logischem GiB (−36,4 %). Die reinen Schreibvorgänge sanken von 51,0 auf 44,2 (−13,3 %). In diesem Abschnitt waren jeweils rund 0,63 % der Daten neu. Die Veeam-Sitzungen dauerten 462,7 und 436,5 Sekunden.
- **Schreiben nach der Indexprüfung von R64.** Der Active Full erreichte 732,5 MiB/s bei geringerem Neudatenanteil. Die Indexsuche benötigte 0,505 direkte Lesevorgänge pro Anfrage. Über den gesamten Job stieg die Zahl der Schreibvorgänge gegenüber R63 um 5,0 %. Am Ende fiel eine große Zusammenführung des Ähnlichkeitsindex an. Im zweiten Lauf mit R64 waren danach 54.612 statt 357.661 Indexseiten im Cache. Auf den ersten 5 GiB stieg die Zahl der Lesevorgänge je Anfrage von 0,28 auf 13,99. Im weiteren Verlauf überschnitten sich die Messungen mit fremden SMB-Sitzungen. Der nächste Ansatzpunkt ist die Auswahl der zu behaltenden Seiten beim Wechsel der Indexgeneration.

## Versuchsaufbau

- Veeam schreibt auf das native Linux-Repository im Systemcontainer. Die Test-VM bindet das FastDup-Verzeichnis dort unter `/repository` ein. Im letzten Wiederholungslauf wurden zusätzlich unabhängige SMB-Sitzungen sichtbar. Der Abschnitt zu R64b grenzt die mögliche Überschneidung ein.
- Alle Active Fulls liefen mit demselben Testjob, acht Aufgaben und der ursprünglichen Einstellung von 4 MB. Der Zeitplan blieb deaktiviert. Verkettete Jobs blieben aus. Kein anderes Repository gehörte zum Versuch.
- Der Lesetest ist ein vollständiges Rücklesen durch den FastDup-Mount auf der VM. Acht parallele Leser verwenden je einen 1-MiB-Puffer. Quelle sind immer dieselben acht VBK-Dateien des morgendlichen Active Full mit zusammen 317.411.549.184 Bytes (295,61 GiB). Dateigröße, Inode und Änderungszeit bleiben beim Lesen gleich. Der SHA-256 jeder Datei wird gegen die vor dem Versuch ermittelte Referenz geprüft. Das misst den lokalen Repository-Pfad bis zur vollständigen Datei. Für einen Restore durch Veeam mit Netzwerk, Entpacken und VM-Start wäre ein eigener Versuch nötig.
- Der erste Stand R56 hatte warme Metadaten und eine abgeschlossene Hintergrundprüfung. Die nachfolgenden Leseläufe begannen kurz nach dem Dienststart. Sie teilen sich das Volume mit dem unabhängigen Scrub. Die Anfangsbedingungen und die Caches unterhalb der virtuellen Platten sind deshalb nur teilweise vergleichbar. Die Ergebnisse sind Einzelmessungen.
- Die Zähler von `sdb` (Metadaten) und `sdc` (DATA) erfassen abgeschlossene Blockgeräte-I/Os der VM inklusive Scrub. Die CPU-Zeit bezieht sich auf den Repository-Prozess. Die Messung des Lesedurchsatzes umfasst auch die Zeit bis zur letzten Prüfsumme. Die FUSE-Latenzen stammen aus Histogrammen.

Während des Rücklesens mit R64 waren alle 428 stabil erfassten Dateideskriptoren unter den beiden Speicherverzeichnissen mit `O_DIRECT` geöffnet. Die Stichprobe enthielt 125 DATA-Container, 277 Ähnlichkeitsindexdateien, 25 Exact-Indexdateien und eine weitere Metadatendatei. Drei während der Abfrage geschlossene Deskriptoren blieben unberücksichtigt. Beim Active Full waren nach rund 140 Sekunden alle 430 erfassten Deskriptoren in diesen Verzeichnissen mit `O_DIRECT` geöffnet. Die Stichproben belegen den direkten Dateizugriff für die erfassten Dateien. Über den Cache des Hypervisors oder der Laufwerke gibt sie keine Auskunft.

## Vom Datenstrom zum wiederverwendbaren Index

**R57 schützt die Reserve.** Auf der VM beträgt das effektive Limit rund 21,54 GiB. FastDup hält 8 % als Reserve frei. Das Wachstum endet früher, bei der Reserve plus der halben Reserve, höchstens 1 GiB zusätzlich. Dieser Puffer verhindert neue Belegungen, ohne bereits genutzte Einträge auszuwerfen. Die normale Verkleinerung unter Speicherdruck bleibt aktiv. Ein Hintergrundthread prüft, ob glibc freigegebene Seiten im Prozess hält. Er darf unter Druck früher reagieren, wenn der vorige Aufruf nachweislich Speicher freigegeben hat. Details enthält die [Beschreibung der Speicherfreigabe](../benchmarks/allocator-reclaim-2026-09-12.md).

**R58 reduziert doppelte Arbeit.** Für bereits gebündelte Leseanfragen ab 256 KiB entfällt das synchrone zusätzliche Vorauslesen. Kleine sequenzielle Zugriffe können weiterhin profitieren. Nach einem Cache-Fehlschlag entfällt die zweite Suche für denselben Chunk. Die Prüfung des physischen Orts für einen Exact-Treffer bleibt erhalten. Dadurch zählt der Cache weniger interne Zugriffe als Treffer.

**R59 vermeidet doppelte Nutzdaten.** Bei zusammengefassten Datensätzen über 4 KiB mit geprüftem Zielcache überspringt FastDup den eigenen Cache für rohe Speicherseiten. Die geprüften Daten bleiben wiederverwendbar. Die Lesegrenzen, die Ausrichtung für Direct I/O und die Inhaltsprüfung ändern sich nicht. Kleine überlappende Zugriffe können die Rohseiten weiterhin teilen.

**R60 trennt ersten Zugriff und Wiederverwendung.** Beim ersten vollständigen Lesen eines Chunks in einem großen sequenziellen Datenstrom spart FastDup die LZ4-Kompression und nutzt nur freien Platz. Bereits mehrfach angeforderte Daten, Teilstücke an Grenzen und benötigte Abhängigkeiten folgen dem normalen Verfahren. Die Eintragsstatistik und kürzlich verdrängte Schlüssel liefern das Signal für Wiederverwendung. Die Ortsnachweise bleiben erhalten.

**R61 bis R63 erhalten den Index und teilen Dateizugriffe.** Der Ähnlichkeitsindex darf ungenutzten Platz aus dem Anteil des exakten Index belegen. Exact kann ihn zurückfordern. Früh erkannte Veeam-Transportprozesse geben einen Hinweis auf den baldigen Speicherbedarf. R63 verwendet außerdem die höchstens 128 Einträge des Caches für offene Dateien dynamisch. Selten genutzte Einträge machen aktiven Dateien Platz. Davon unabhängig halten aktive Indexleser ihre Dateien offen. Ein Scan darf sie nicht verdrängen. Pro Lesevorgang wird ein gemeinsamer, frischer Metadatenstand für Cache-Schlüssel, Dateiende und Ausrichtung verwendet. Externes Kürzen einer Datei bleibt erkennbar. R61 und R62 wurden gebaut und lokal geprüft. Alle drei Änderungen wurden auf der VM zusammen getestet.

**R64 nutzt die Prüfung beim Start.** Bereits geprüfte Indexseiten einer Partition dürfen sofort bisher ungenutztes Budget belegen. Das gilt nur für einen aktuellen Speicherstand ohne Druck, ausstehende Rückgaben oder angekündigten Bedarf. Die Prüfung liest bis zu 64 aufeinanderfolgende 4-KiB-Seiten gemeinsam und speichert für die Zuordnung zu den Buckets nur die benötigten Felder. Für große Partitionen gelten feste Speichergrenzen mit seitenweisem Rückfall. Prüfsummen, strukturelle Prüfung und unabhängiges Nachlesen bleiben erhalten.

## Rücklesen derselben Sicherungen

| RPM | Dauer (s) | MiB/s | CPU-s/GiB | Anteil über 50 ms | Daten-I/Os/GiB | Daten-MiB/GiB | Metadaten-I/Os/GiB | Scrub (GiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| R56 | 917,3 | 330,0 | 9,60 | 1,69 % | 7.975,5 | 372,5 | 28,4 | 0,00 |
| R57 | 873,1 | 346,7 | 9,20 | 1,02 % | 6.689,2 | 325,6 | 244,3 | 2,32 |
| R58 | 851,0 | 355,7 | 8,56 | 0,29 % | 7.136,7 | 321,6 | 327,9 | 1,41 |
| R59 | 799,7 | 378,5 | 8,16 | 0,15 % | 7.006,5 | 333,7 | 287,4 | 1,80 |
| R60 | 784,6 | 385,8 | 8,03 | 0,17 % | 6.714,8 | 330,4 | 302,4 | 1,77 |
| R63 | 782,2 | 387,0 | 7,72 | 0,16 % | 6.694,7 | 323,0 | 272,1 | 1,52 |
| R64 | 799,7 | 378,5 | 7,65 | 0,20 % | 6.519,3 | 322,0 | 288,7 | 0,38 |

Die Zeit unter der Reserve ergibt sich aus den rund drei Sekunden auseinanderliegenden Stichproben. Das Minimum bezieht sich auf den Cache für verifizierte Nutzdaten ab 80 GiB Lesefortschritt. Die letzten beiden Spalten zählen ausschließlich Seiten des Ähnlichkeitsindex. Die Trim-Zeit ist die Summe der erfassten Aufrufzeiten.

| RPM | Minimum ab 80 GiB (GiB) | Unter Reserve (s) | Trims | Trim-Zeit (s) | LZ4-Versuche/GiB | Dekompressionen/GiB | Indexseiten anfangs | Indexseiten am Ende |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| R56 | 0,60 | 115,2 | 11 | 7,14 | 7.438 | 8.147 | 0 | 0 |
| R57 | 8,03 | 48,4 | 24 | 11,44 | 6.755 | 8.001 | 199.538 | 0 |
| R58 | 8,66 | 31,9 | 17 | 7,19 | 6.813 | 4.144 | 227.884 | 0 |
| R59 | 13,68 | 33,1 | 20 | 7,00 | 6.871 | 4.148 | 203.835 | 0 |
| R60 | 11,05 | 16,2 | 16 | 8,58 | 5.583 | 4.119 | 165.529 | 0 |
| R63 | 11,64 | 18,0 | 17 | 7,13 | 5.506 | 4.136 | 179.434 | 137.575 |
| R64 | 9,84 | 30,1 | 16 | 6,45 | 5.550 | 4.137 | 404.911 | 357.661 |

Alle 7 kompletten Durchläufe stimmen bei allen acht Dateien mit der Referenz überein. R56 benötigte insgesamt 8.003,9 Leseoperationen je GiB auf beiden Geräten, R64 noch 6.808,0. Das sind 14,9 % weniger. Auf dem DATA-Volume allein sank die Zahl der Leseoperationen um 18,3 %. Die Metadatenlast stieg gegenüber dem warmen R56. Die CPU-Zeit pro GiB sank um 20,4 %.

Der größere Index blieb trotz des sequenziellen Lesens erhalten. Am Ende hatte R64 noch 357.661 von ursprünglich 404.911 Seiten im Speicher (88,3 %). Das entspricht rund 1,36 GiB für den Ähnlichkeitsindex.

Beim Lesen der ersten Dateien war R64 langsamer als R63. Bis zur jeweils letzten Probe vor 16 GiB las R64 mit 305 MiB/s und R63 mit 377 MiB/s. Auf dem Metadatengerät fielen in diesen knapp 16 GiB 49.713 bzw. 40.068 Leseoperationen mit im Mittel 2,52 bzw. 1,54 ms an. Im mittleren Abschnitt von 32 bis 272 GiB erreichte R64 404,3 MiB/s und R63 402,5 MiB/s. Hier wurden die zeitlich nächstliegenden Messpunkte verwendet. Am Ende las jeweils nur noch ein Thread die letzte Datei, bei R64 für 21,5 und bei R63 für 18,8 Sekunden. Der einzelne Lauf trennt die Effekte der Indexbelegung und der schwankenden Gerätezeiten nicht.

Der Unterschied beim Start lässt sich am Exact-Index eingrenzen. R56 begann mit 103.025 Exact-Seiten und musste für die Indexsuche im gesamten Leselauf eine Seite anfordern. R63 begann mit 58.835 und R64 mit 39.944 Seiten. Bis zur Probe nahe 32 GiB entfielen bei R64 schon 54.682 der insgesamt 59.763 Exact-Lesevorgänge auf diesen ersten Abschnitt. Dazu kamen im ganzen R64-Lauf 10.878 separat gezählte Exact-Zugriffe der Hintergrundprüfung. Diese Zahlen sind FastDup-Zähler. Sie sind in den Blockgerätemessungen bereits enthalten, soweit die Zugriffe die Geräte erreichten.

### Systemaufrufe

Je eine 20-Sekunden-Stichprobe mit `perf stat` am Repository-Prozess während des Lesens. Die Verhältnisse beschreiben Aufrufe im gesamten Prozess. Weder `openat` noch `statx` verursacht zwangsläufig einen Gerätezugriff.

| RPM | pread64 | openat | statx | openat je pread64 | statx je pread64 |
| --- | ---: | ---: | ---: | ---: | ---: |
| R58 | 50.302 | 48.415 | 356.636 | 0,96 | 7,09 |
| R59 | 54.825 | 57.116 | 378.949 | 1,04 | 6,91 |
| R60 | 53.850 | 55.278 | 368.411 | 1,03 | 6,84 |
| R63 | 57.533 | 16.873 | 178.710 | 0,29 | 3,11 |
| R64 | 51.547 | 13.316 | 161.029 | 0,26 | 3,12 |

Zwischen R60 und R63 sank die Zahl der Dateiöffnungen je Leseaufruf in diesen Stichproben um 71,4 %, die der Metadatenabfragen um 54,6 %. Offene Deskriptoren bleiben während der Nutzung gültig, auch wenn sie in der Zwischenzeit aus dem Cache ausscheiden.

## Anschließende Veeam Active Fulls

R64b bezeichnet einen zweiten Lauf mit demselben Paket und durchgängig demselben Repository-Prozess. Er begann nach der Zusammenführung des Ähnlichkeitsindex und dem vollständigen Rücklesen der neuen Dateien aus R64. Die Sitzungsdauer kommt aus Veeam. Die getrennte Messdauer umfasst auch den kurzen Vor- und Nachlauf der Erfassung. Der Durchsatz ist die von FastDup bestätigte logische Schreibmenge pro Sekunde dieser Messdauer. Die Menge neu zu speichernder Chunk-Daten schwankt zwischen den Jobs. Jeder Lauf verändert den Deduplizierungsbestand. Daraus allein lässt sich kein prozentualer Gewinn beim Schreiben ableiten.

| RPM | Veeam (s) | Messung (s) | Geschrieben (GiB) | MiB/s | Neu (GiB) | Suchanfragen | Index-Lesevorgänge | Je Suche | Veeam-Swap (GiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| R56 | 596,6 | 609,6 | 295,88 | 497,0 | 11,74 | 83.348 | 277.278 | 3,327 | 2,84 |
| R57 | 462,7 | 474,2 | 295,88 | 639,0 | 1,93 | 13.435 | 111.990 | 8,336 | 1,70 |
| R63 | 436,5 | 443,2 | 295,92 | 683,8 | 1,90 | 11.745 | 47.323 | 4,029 | 0,00 |
| R64 | 411,6 | 413,7 | 295,92 | 732,5 | 1,14 | 7.585 | 3.828 | 0,505 | 0,00 |
| R64b | 431,5 | 434,1 | 295,92 | 698,1 | 1,04 | 6.848 | 83.867 | 12,247 | 0,00 |

Eine Suche ist eine Reduktionsanfrage. Die Index-Lesevorgänge sind von FastDup gezählte Zugriffe mit Grund `indexLookup` im Ähnlichkeitsindex. Mehrere Zugriffe je Anfrage sind möglich. Als Veeam-Swap ist die höchste beobachtete Belegung der Transport-Cgroup seit deren Start angegeben. Bei R56 begann die Abfrage dieser Cgroup erst während der Sitzung. Die Spitzenwerte sind keine Summe über die Laufzeit.

### Welche Zugriffe der Indexcache spart

| RPM | Seiten am Start | Minimum | Am Ende | Treffer | Fehlzugriffe | Trefferquote | Direkt gelesen (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| R56 | 0 | 0 | 211.056 | 4.345.737 | 319.224 | 93,16 % | 1.083,1 |
| R57 | 0 | 0 | 98.733 | 764.075 | 121.250 | 86,30 % | 437,5 |
| R63 | 137.575 | 137.575 | 183.801 | 684.036 | 52.155 | 92,92 % | 184,9 |
| R64 | 357.661 | 357.661 | 400.214 | 775.976 | 90.863 | 89,52 % | 15,0 |
| R64b | 54.612 | 54.612 | 139.092 | 352.447 | 93.506 | 79,03 % | 327,6 |

Die Trefferquote bezieht sich auf alle Suchen nach einer Seite des Ähnlichkeitsindex, über den vollständigen Job summiert. Ein fehlender Eintrag löst nicht zwangsläufig einen Gerätezugriff aus. Beispielsweise können mehrere Leser auf dieselbe laufende Anfrage warten. Die letzte Spalte zählt die angeforderten Bytes aus direkten 4-KiB-Lesevorgängen des Index. Die Blockgerätezähler des Metadatenvolumes umfassen zusätzlich alle anderen Zugriffe.

### Last auf beiden Volumes während des ganzen Active Full

Die ersten drei Zahlen sind absolute Geräteoperationen über die gesamte Messdauer. Die letzten beiden Spalten geben die von den virtuellen Blockgeräten übertragene Datenmenge an. Enthalten sind auch die Anlaufphase, alle Checkpoints und die unabhängige Prüfung.

| RPM | Lesen | Schreiben | I/Os gesamt | Gesamt je GiB | Gelesen (GiB) | Geschrieben (GiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| R56 | 376.818 | 40.059 | 416.877 | 1.409,0 | 4,43 | 3,68 |
| R57 | 266.042 | 24.834 | 290.876 | 983,1 | 4,79 | 1,06 |
| R63 | 163.345 | 22.510 | 185.855 | 628,1 | 3,54 | 0,91 |
| R64 | 57.468 | 23.642 | 81.110 | 274,1 | 1,34 | 1,89 |
| R64b | 102.493 | 20.388 | 122.881 | 415,3 | 0,62 | 0,74 |

### Vergleich im selben Fortschrittsbereich

Für jeden Active Full wird der Bereich von 8 bis 272 GiB logisch geschriebenen Daten ausgewertet. Gerätezugriffe sind pro logischem GiB angegeben. Der neue Anteil enthält auch die schon vor dem Checkpoint veröffentlichten Daten. p99 ist die obere Grenze des entsprechenden FUSE-Latenzintervalls.

| RPM | MiB/s | Anteil neu | Meta lesen | Daten lesen | Meta schreiben | Daten schreiben | CPU-s/GiB | p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| R56 | 621,2 | 4,134 % | 882,3 | 238,5 | 92,0 | 17,3 | 3,28 | 25,00 |
| R57 | 842,0 | 0,638 % | 330,4 | 103,4 | 45,9 | 5,1 | 1,96 | 5,00 |
| R63 | 867,1 | 0,633 % | 175,7 | 88,4 | 39,5 | 4,7 | 1,96 | 2,50 |
| R64 | 947,4 | 0,355 % | 26,5 | 28,6 | 36,5 | 4,4 | 1,80 | 2,50 |
| R64b | 898,6 | 0,317 % | 250,4 | 32,4 | 32,9 | 3,4 | 1,81 | 5,00 |

R57 und R63 sind besonders gut vergleichbar. Im selben Bereich waren 0,638 % und 0,633 % der geschriebenen Bytes neu. Die Zahl der Metadaten-Lesevorgänge pro GiB sank um 46,8 %. Der Active Full dauerte 26,2 Sekunden weniger. Nach R57 musste die Ähnlichkeitssuche den Index neu einlesen. Bei R63 standen nach dem Rücklesen noch 137.575 Seiten bereit. Die Zahl der direkten Indexlesevorgänge pro Suchanfrage sank von 8,34 auf 4,03. Die Zahl der Suchanfragen selbst unterschied sich, daher steht sie in der Tabelle neben dem Verhältnis.

R64 erreichte im Abschnitt von 8 bis 272 GiB mit nur 0,355 % neuen Daten 947,4 MiB/s. Auf beiden Volumes zusammen fielen 96,0 Zugriffe je logischem GiB an. Davon waren 40,9 Schreibvorgänge. Die Trefferquote bei Zugriffen auf Seiten des Ähnlichkeitsindex lag in diesem Abschnitt bei 98,70 %. Die anderen Stände hatten einen höheren Neudatenanteil und mehr Suchanfragen. Auch die Last der Hintergrundprüfung variierte. Sie las über den gesamten Active Full bei R57 3,44 GiB, bei R63 2,66 GiB und bei R64 0,18 GiB.

### Wie sich der Wechsel der Indexgeneration auswirkte

Über den gesamten Active Full zählte R64 gegenüber R63 105.877 weniger Lesevorgänge. Auf dem DATA-Volume sank die Zahl der Schreibvorgänge von 2.537 auf 2.452. Auf dem Metadatenvolume stieg sie von 19.973 auf 21.190. Das erklärt den Anstieg um insgesamt 1.132 Schreibvorgänge trotz der niedrigeren Rate im mittleren Abschnitt.

In den letzten 28,7 Sekunden der Messung schrieb das Metadatengerät 1.155,6 MiB. In diesem Zeitraum forderte FastDup im Ähnlichkeitsindex 333,5 MiB für die Zusammenführung und 342,7 MiB für die Prüfung an. Für die eigentliche Suche waren es 0,31 MiB. Vor diesem Abschnitt lag die Trefferquote bei 98,82 %. Während der Zusammenführung stieg die Zahl der Fehlzugriffe stark an. Das erklärt die niedrigere Trefferquote in der Gesamttabelle. Die Zeitreihe belegt den zeitlichen Zusammenhang, erlaubt aber keine genaue Zuordnung jeder Schreiboperation auf dem Gerät.

Auch nach dem Messende lief noch Arbeit. In den 22,8 Sekunden bis zum ersten Messpunkt des nächsten Rücklesens kamen 1.054,2 MiB Prüfanforderungen für den Ähnlichkeitsindex hinzu. Das Metadatengerät verzeichnete 9.042 Lese- und 1.348 Schreibvorgänge. Diese Zahlen sind in der Jobtabelle nicht enthalten. Der Cache zählte 400.214 entfernte Indexseiten und hatte danach einen Bestand von 54.612 Seiten. Der Repository-Prozess lief durch. Beim Freigeben alter Indexdateien entfernt FastDup die mit deren Hash gekennzeichneten Seiten. Die alten Seiten lassen sich für geänderte Dateien nicht ungeprüft übernehmen.

### Zweiter Active Full nach der Zusammenführung

Für R64b blieb der Repository-Prozess aktiv. Veeam startete 13,0 Sekunden nach dem Rücklesen der neuen Dateien aus R64. Diesmal waren anfangs 54.612 Seiten des Ähnlichkeitsindex im RAM. Auf 6.848 Suchanfragen entfielen 83.867 direkte Indexlesevorgänge. Das entspricht 12,247 je Anfrage gegenüber 0,505 beim ersten Lauf. Nach Abschluss waren 139.092 Seiten im Cache.

**Mögliche Fremdlast ab Sekunde 98.** Der Vorabcheck zeigte keine SMB-Sitzungen. Der Abschlusscheck und die nachfolgende Abfrage um 17:50:10 Uhr MEZ zeigten 26 Sitzungen mit zwei offenen Dateien auf FastDup. Die Sitzungen entstanden zwischen 17:43:45 und 17:44:05 Uhr. Die offenen Dateien lagen außerhalb des nativen Veeam-Ziels. Die Sitzungen allein beweisen keine bestimmte I/O-Last. Die Messwerte des Gesamtprozesses und beider Geräte können ab diesem Zeitpunkt weitere Arbeit enthalten. Damit ist R64b ein erfolgreicher Funktionstest und ein zusätzlicher Leistungsdatenpunkt unter möglicher Fremdlast. Für die Abgrenzung des Cache-Effekts ist der erste Abschnitt vor diesen Verbindungen besonders wichtig.

Die ersten 5 GiB waren nach 74,7 Sekunden bei R64 und nach 78,9 Sekunden bei R64b geschrieben. Sie hatten mit 1,399 % und 1,372 % einen ähnlichen Neudatenanteil. Bei linearem Abgleich der Stichproben auf diesen Fortschritt fielen bei R64 rund 191 direkte Indexlesevorgänge auf 683 Suchanfragen an. Bei R64b waren es rund 7.415 auf 530 Anfragen. Das entspricht 0,28 gegenüber 13,99 Lesevorgängen je Anfrage in diesem kurzen Anfangsabschnitt. Der Abstand blieb bis 32 GiB sichtbar. Dafür brauchte R64 116,6 Sekunden und R64b 129,8 Sekunden. Auf eine Anfrage entfielen bis dahin 0,30 bzw. 17,65 direkte Indexlesevorgänge. Die Zahl der Suchanfragen und ihre Verteilung bleiben von Job zu Job verschieden.

Die längeren Abschnitte überlappen sich mit den beobachteten Verbindungen. Zwischen 8 und 112 GiB waren bei R64 0,689 % und bei R64b 0,636 % der Daten neu. Im ersten Lauf fielen 34,4 Lesevorgänge am Metadatengerät je GiB an. Im zweiten Lauf waren es 516,8. Die reinen Schreibvorgänge beider Volumes lagen mit 42,4 und 41,4 je GiB nahe beieinander. Die logische Schreibrate betrug 871,0 und 752,8 MiB/s. Auf eine Suchanfrage entfielen 0,46 bzw. 13,64 direkte Indexlesevorgänge.

Im nächsten Abschnitt sank der Suchbedarf und der zweite Lauf war etwas schneller. Von 112 bis 224 GiB benötigte R64b noch 8,58 direkte Indexlesevorgänge pro Anfrage gegenüber 1,09 bei R64. Es gab aber nur noch 980 bzw. 1.114 Anfragen in diesem Abschnitt. R64b erreichte 1.038,2 MiB/s und R64 1.012,0 MiB/s. Der zusätzliche I/O-Aufwand fällt beim Durchsatz vor allem in Abschnitten mit vielen Suchanfragen auf.

Die Veeam-Sitzung dauerte 431,5 Sekunden. Das Frontend erreichte 698,1 MiB/s. Zwischen 8 und 272 GiB lag der Anteil neuer Daten bei 0,317 %. In diesem Abschnitt entfielen 319,1 Gerätezugriffe auf ein logisches GiB, darunter 36,3 Schreibvorgänge. Die Trefferquote des Ähnlichkeitsindex betrug in diesem Abschnitt 78,11 %. Über den gesamten Job forderte FastDup im Ähnlichkeitsindex 6,0 MiB für die Zusammenführung und 50,3 MiB für die Prüfung an.

Der zweite Lauf zeigt die Leistung desselben Paketstands nach einer Indexzusammenführung. Mit dem Datenbestand haben sich die Indexstruktur, die Verteilung der Suchanfragen und die Last der Hintergrundprozesse geändert. Aus der Differenz des Gesamtdurchsatzes lässt sich deshalb kein isolierter Cache-Effekt berechnen.

Ein sinnvoller nächster Test wäre, bei der Zusammenführung einen begrenzten Teil des vorhandenen Cache-Budgets für bereits geprüfte Seiten der neuen Generation freizuhalten. Vorrang sollten Seiten haben, deren Schlüsselbereiche zuletzt tatsächlich gefragt waren. Die Zuordnung muss über die neue Generation und deren validierte Inhalte erfolgen. Alte Ortsangaben dürfen die neue Generation nicht autorisieren. So ließe sich messen, wie viele erste Zugriffe sich ohne zusätzlichen Lesedurchgang sparen lassen.

### Was die Schreibrate noch begrenzt

Die folgende Tabelle bezieht sich ebenfalls auf den Bereich von 8 bis 272 GiB. FastDup erfasst, wie lange es die Annahme neuer Änderungen pausiert. Das geschieht unter anderem, wenn ein Checkpoint länger als fünf Sekunden dauert oder zu viele Daten auf die dauerhafte Ablage warten. Die Sperrzeit kann sich mit laufender Arbeit überschneiden. Sie ist keine Vorhersage des möglichen Zeitgewinns. Die bestehende Begrenzung blieb aktiv.

| RPM | Dauer (s) | Gesperrt (s) | Anteil | Checkpoints (s) | Planung (s) | Metadaten-Commit (s) | Davon Manifeste (s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| R56 | 435,2 | 197,8 | 45,5 % | 431,7 | 273,7 | 25,2 | 15,6 |
| R57 | 321,1 | 127,8 | 39,8 % | 282,8 | 202,3 | 66,8 | 51,3 |
| R63 | 311,8 | 119,7 | 38,4 % | 274,6 | 174,9 | 81,6 | 63,5 |
| R64 | 285,3 | 93,1 | 32,6 % | 254,1 | 112,1 | 124,9 | 103,6 |
| R64b | 300,9 | 106,1 | 35,3 % | 272,5 | 166,6 | 83,9 | 66,7 |

Die Phasen sind verschachtelt. Die Manifestplanung umfasst unter anderem die Bestimmung der Chunk-Grenzen, Hashing, Exact-Suche, Kodierung und die Veröffentlichung von Containern. Die Zeit für das Festschreiben der Manifeste ist im Metadaten-Commit enthalten. Die Tabelle verwendet die fortlaufenden Zeitzähler der VM mit linear interpolierten Intervallgrenzen. Die Lage einzelner Checkpoints kann die Werte an beiden Rändern verschieben.

Bei R64 war die Annahme neuer Änderungen im Vergleichsabschnitt insgesamt 93,1 Sekunden geschlossen. Von den 20 Stichproben mit geschlossener Annahme entfielen 18 auf einen Checkpoint über fünf Sekunden und zwei auf die Menge noch nicht gesicherter Daten. Aus diesen Stichproben lässt sich kein exakter Zeitanteil je Ursache ableiten. Besonders auffällig ist das Festschreiben der Manifeste. Die erfasste Zeit stieg zwischen R63 und R64 von 63,5 auf 103,6 Sekunden, während die Planung von 174,9 auf 112,1 Sekunden sank. Für die nächste Messung lohnt es sich, die Zeit für Kodierung, Dateizugriff und Synchronisation beim Festschreiben getrennt zu erfassen.

In 30-Sekunden-Stichproben mit `perf` am Repository-Prozess während des Schreibens entfielen bei R63 und beim ersten R64-Lauf jeweils rund 22 % der CPU-Stichproben im Benutzerkontext auf die AVX-512-Implementierung von BLAKE3 und rund 10 % auf die Berechnung der Chunk-Grenzen mit AVX2/BMI2. Bei R64b waren es 25 % und 12 %. Diese Werte betreffen rechnende Threads. Sie messen keine Wartezeiten auf den Datenträger.

### Reservierung für Veeam

Der Hintergrundthread liest alle zwei Sekunden Prozesszahl und Speicherbelegung aus der Cgroup von `veeamtransport.service`. Der dauerhafte Dienst zählt nicht als aktiver Worker. Die Schätzung beträgt 1 GiB je zusätzlichem Prozess, zusammen höchstens ein Drittel des effektiven Limits, abzüglich der bereits belegten Bytes. Bei fehlender Cgroup oder ohne aktive Worker entfällt der Zuschlag. Die Begrenzung berücksichtigt schon abgegebene Cache-Seiten auch dann, wenn der Allocator sie noch hält. Sie verändert weder die Swap-Konfiguration noch das Speicherlimit des Systems.

| RPM | Worker ab (s) | Erster Trim (s) | Über 1 GiB (s) | Prognose max. (GiB) | RAM davor (GiB) | RAM min. (MiB) | Cache min. (GiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| R57 | 44,5 | 77,4 | 66,5 | 0,00 | 2,24 | 5,6 | 0,39 |
| R63 | 42,5 | 55,0 | 67,5 | 6,98 | 9,11 | 1.275,6 | 2,23 |
| R64 | 43,5 | 55,0 | 70,5 | 7,01 | 9,28 | 1.693,4 | 3,24 |
| R64b | 43,0 | 60,0 | 74,0 | 7,00 | 9,25 | 1.794,7 | 3,83 |

Alle Zeiten beginnen mit der Erfassung vor dem Job. Die Cgroup-Daten stammen aus Stichproben im Abstand von etwa einer Sekunde. Die Prozesswerte wurden in der Regel alle fünf Sekunden erfasst. Der Zeitpunkt der ersten beobachteten Speicherfreigabe durch glibc ist dadurch auf dieses Intervall begrenzt. „RAM davor“ bezeichnet den höchsten verfügbaren RAM zwischen dem Start der Worker und der ersten Beobachtung von mehr als 1 GiB beim Transportdienst. Das Cache-Minimum bezieht sich auf verifizierte Nutzdaten während des Jobs. Für R56 fehlen die ersten Sekunden der Cgroup-Beobachtung.

Bei R57 erreichte der Transportdienst 1 GiB, bevor glibc erstmals Speicher zurückgab. Der freie Arbeitsspeicher sank auf 5,6 MiB, der Transportdienst nutzte zeitweise 1,70 GiB Swap. Bei R63 und R64 gab FastDup Speicher bereits rund 12 bzw. 15 Sekunden vor dieser Marke zurück. Bei R64 blieben zu diesem Zeitpunkt alle 357.661 am Anfang vorhandenen Indexseiten erhalten. Der verfügbare RAM stieg von rund 2,9 auf 9,3 GiB. Während des gesamten Jobs sank er in den Einsekundenproben nie unter 1.693 MiB. Die Transportdienste der beiden Läufe nutzten keinen Swap. Es gab in den überwachten Zeiträumen keine Prozessabbrüche wegen Speichermangels.

## Veeam-Sitzungen und Löschschutz

| RPM | Start (MEZ) | Ende (MEZ) | Scrub (GiB) |
| --- | ---: | ---: | ---: |
| R56 | 15:14:44 | 15:24:41 | 0,00 |
| R57 | 15:45:26 | 15:53:09 | 3,44 |
| R63 | 16:57:23 | 17:04:39 | 2,66 |
| R64 | 17:21:26 | 17:28:17 | 0,18 |
| R64b | 17:42:07 | 17:49:18 | 0,00 |

Alle fünf Läufe erreichten in Veeam und in jeweils allen acht Aufgaben den Status `Success`. Die Dienstidentitäten blieben je Lauf unverändert, das Repository blieb eingebunden und die Systemprotokolle der geprüften Dienste enthielten keine Einträge mit Fehlerpriorität. Hier stehen die acht Veeam-Verarbeitungsraten je Job in der Reihenfolge der alphabetisch sortierten VM-Namen. Die Werte stammen aus `processingRate` (MB/s). Die Aufgaben laufen zeitlich versetzt und ihre Raten lassen sich nicht zum Durchsatz des Gesamtjobs addieren.

| RPM | VM 1 | VM 2 | VM 3 | VM 4 | VM 5 | VM 6 | VM 7 | VM 8 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| R56 | 96,9 | 79,2 | 77,7 | 108 | 80,3 | 141,6 | 82,5 | 90,4 |
| R57 | 102,1 | 118,1 | 104,1 | 119 | 117 | 91,6 | 114,1 | 112,4 |
| R63 | 112,3 | 113,7 | 109,3 | 116,9 | 114,9 | 104,8 | 108,8 | 107,6 |
| R64 | 122 | 123,6 | 118,9 | 126,5 | 124,4 | 114,7 | 118,2 | 121,6 |
| R64b | 113,5 | 114,9 | 112,2 | 119,1 | 116,7 | 106,6 | 110,9 | 109,1 |

Die freien Kapazitäten in GiB stammen aus `df -B1` vor und nach jedem Lauf. Der Mount berücksichtigt die FastDup-Reserve. Die Änderung der freien Kapazität hängt auch von laufender Speicherbereinigung und Indexverwaltung ab.

| RPM | Repo vorher | Repo danach | Meta danach | DATA danach | Nachweis unter `.artifacts/io-opt/` |
| --- | ---: | ---: | ---: | ---: | --- |
| R56 | 613,91 | 611,69 | 45,70 | 691,65 | `native-20261230T141442Z` |
| R57 | 611,69 | 611,30 | 45,36 | 691,26 | `native-20261230T144518Z` |
| R63 | 611,29 | 610,99 | 45,03 | 690,95 | `native-20261230T155720Z` |
| R64 | 610,96 | 610,74 | 44,54 | 690,70 | `native-20261230T162115Z` |
| R64b | 610,87 | 610,67 | 46,15 | 690,63 | `native-20261230T164155Z` |

Am Vormittag hatte die Zeitsprungerkennung des Testcontainers den Löschschutz für neue Sicherungen angehalten. Die Ursache der Veeam-Warnung beschreibt [KB4482](https://www.veeam.com/kb4482). Der Job war inaktiv, die Uhr synchronisiert und beide Sichtweisen auf das Dienstverzeichnis zeigten denselben Inode. Um 14:57:35 Uhr MEZ wurde nach Freigabe ausschließlich `/etc/veeam/immureposvc/retainLock` im Testcontainer entfernt. Danach wurde dort `veeamtransport.service` neu gestartet. Veeam erzeugte sein geschütztes `timeLog` erneut. Die Zeitsprungerkennung blieb aktiv, die Aufbewahrung bei sieben Tagen. Ich habe keine Sicherungen manuell gelöscht oder nachträglich mit einem Attribut versehen.

Für jeden vollständigen Active Full stimmten die acht Wiederherstellungspunkte und Dateigrößen mit dem Veeam-Katalog überein. Das Feld `isImmutable` hatte in der Katalogauswertung keinen Wert. Der Schutz wurde daher direkt am Dateiattribut `i` kontrolliert. Host und Container sahen dieselben Inodes. Für jede Datei ließen sich 64 KiB am Anfang, in der Mitte und am Ende lesen.

Der Abgleich um 17:50:31 Uhr MEZ erfasste 40 von 40 geschützten VBK-Dateien der erfolgreichen Nachmittagsläufe. Den acht Dateien der Sitzung vom Morgen fehlte das Attribut weiterhin. Auf echte Backup-Repositorys wurde für diese Prüfung nicht zugegriffen.

Zusätzlich wurden die acht neu geschriebenen und geschützten VBK-Dateien des ersten R64-Laufs mit insgesamt 317.466.066.944 Bytes vollständig über den Container-Mount gelesen. In 792,1 Sekunden ergaben sich 382,2 MiB/s. FastDup meldete keine Lese- oder Integritätsfehler. Für diese neuen Inhalte entstanden dabei die ersten SHA-256-Werte. Die unabhängige Referenzprüfung in der Lesetabelle gilt nur für die Dateien vom Morgen. Ein VM-Restore war kein Bestandteil dieses Versuchs.

Zum Abschluss meldete der Agent das Repository als online. Alle neun geprüften Dienste waren aktiv. Die installierte und die laufende Binärdatei waren identisch. Die Hintergrundprüfung meldete 17.970 von 17.970 Containern geprüft. Die Schreibannahme war offen. Der Repository-Prozess meldete keine Lese-, Schreib- oder Integritätsfehler. Auf dem Test-Repository war kein Veeam-Job mehr aktiv. Der letzte Veeam-Status war `Success`. Die freigegebene Sperrdatei war nicht erneut aufgetaucht.

## Reproduzierbarkeit

Alle Paketstände verwenden `fastdup-0.8.1-<Release>.el10.x86_64`. R56 war bei Beginn installiert. Die Paketstände basieren auf `8f10f2eeb0a41ccc32cb21e4093db7ad20111588` zuzüglich der jeweils gesicherten Arbeitskopie. Der Commit allein beschreibt den Stand nicht. Die lokalen Nachweise sind in `.artifacts/cache-20261230/builds.json` zusammengefasst. Sie verweisen auf RPM, SHA-256, Laufzeit-Binärdatei, Update-Beleg und Patch. Zu jedem Build gehören unter `.artifacts/io-opt/rpm-<Release>/` der Patch samt neuen Dateien, Dateimanifest, Werkzeugversionen, Bauprotokoll und Bibliotheksprüfung. Die Prüfsummen der RPMs und der laufenden Binärdateien sind unterschiedliche Werte.

| RPM | Installation | SHA-256 |
| --- | --- | --- |
| R56 | ab R55 | `409fbdb17e78252b3aec29f257987e4fa7ea92f2e5f8908ec031daa8f1343294` |
| R57 | ab R56 | `a8df1d7650efd59939bd3799669a4a6b44aec6f410572102b5b83c768eb05273` |
| R58 | ab R57 | `19740eed23fd8fe92b887d3dbc9c1161692a53430a8be4c21f73a3ba78888369` |
| R59 | ab R58 | `27227fa5fc521b25540dac2f8d965bfd02e47e14e380dd992d148960bf4c9a9b` |
| R60 | ab R59 | `21709684a3b2636539c80ed51e5f861943a10e7bbfc4f6a188f816c4c746b68f` |
| R61 | nur gebaut | `96306198b0cf76873abea5562c5902288040716029eab0b528fc655778b642a6` |
| R62 | nur gebaut | `a2dfe84d2203df421973e38371bf44a994554540afa9c0c2fdacb2f2416024f6` |
| R63 | ab R60 | `02d66a428674a866799c20e43df941289dfb6689583ae84cd34a23e271c07057` |
| R64 | ab R63 | `79ba6df168481b86473b30f4d867319b8eac5fecbbb519466f4d366192147784` |

Die beiden gesicherten Arbeitsstände von R56 und R64 wurden in einem getrennten temporären Git-Index rekonstruiert. Alle 453 bzw. 454 Eingabedateien stimmten mit den jeweiligen Paketmanifesten überein. Unter `.artifacts/cache-20261230/` liegt der direkt anwendbare Unterschied zwischen diesen Ständen als `r56-to-r64.patch`. Seine SHA-256 ist `45543ecfc29fc03663443594058300c0e8d86c08046d948a3e70113e2f447286`. Der getrennte Patch `after-r64.patch` enthält die nach dem Paketbau überarbeiteten Tests, Entwicklungsabhängigkeiten und Berichte. Beide Patches wurden durch erneutes Anwenden und Vergleich der resultierenden Git-Bäume geprüft.

Die Rohdaten und Patches sind lokale Laborartefakte. Die veröffentlichten Tabellen enthalten die Messwerte für die einzelnen Läufe. Die lokalen Tests prüfen Funktion, Speichergrenzen und Korruption. Ihre Laufzeiten sind kein Maß für die Leistung der Veeam-Umgebung.

Nach dem Paketbau wurden nur Testcode, dessen Entwicklungsabhängigkeiten und die Dokumentation geändert. Die Produktionsquellen wurden gegen das Paketmanifest und die gesicherten Quellstände geprüft. Ein Lauf von `cargo test --locked --workspace --all-targets --no-fail-fast` bestand mit 1.271 erfolgreichen und 31 absichtlich übersprungenen Tests. `cargo clippy --locked --workspace --all-targets -- -D warnings` sowie `bash scripts/verify.sh --full` bestanden ebenfalls, letzteres mit 1.267 Rust- und 78 UI-Tests. Die beiden Rust-Läufe überschneiden sich.

Zwei fehlerhafte Annahmen der Integrationstests ließen sich in einer temporären Test-Cgroup mit `MemoryHigh=512M`, `MemoryMax=768M` und `MemorySwapMax=0` nachstellen. Bei etwa 56 MiB freiem Speicher darf FastDup das Wachstum bereits einstellen, obwohl die harte 8-Prozent-Reserve noch frei ist. Die Tests prüfen jetzt die Ablehnung durch den Cache und verlangen weiterhin null erneute DATA-Lesevorgänge für identische Exact-Verweise. Die beiden Tests bestanden mit rund 37, 56, 83 und 99 MiB anfänglichem Spielraum. Der UI-Sprachtest wartet auf das von React aktualisierte Sprachattribut des Dokuments.

Die großen Indextests und die Tests für Manifeste, Namespaces und strukturierte Beispieldaten verwenden private temporäre Verzeichnisse. Nach zwei aufeinanderfolgenden vollständigen Läufen wuchs `.artifacts/tests` jeweils um rund 2,5 MiB. Das ist die verbleibende Belegung in diesem Verzeichnis. Sie enthält weder den kurzzeitigen Platzbedarf während der Tests noch die Artefakte des Compilers.
