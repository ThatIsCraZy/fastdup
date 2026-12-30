# Lohnt sich für FastDup ein eigenes Dateisystem?

**Empfehlung vom 30.12.2026 — XFS beibehalten.** Wenn nach den laufenden
Optimierungen viele kleine Objektveröffentlichungen den nächsten Commit
verzögern, lohnt sich ein Versuch mit vorab reservierten Segmentdateien auf
XFS. Erst der Vergleich desselben Segmentformats auf XFS und einem
Rohblockgerät zeigt den zusätzlichen Nutzen eines XFS-Ersatzes. Für ein
eigenes Linux-Dateisystem gibt es bislang keinen Leistungsnachweis.

Im ersten Messfenster entfallen 99,0 % der von FastDup erfassten
Metadaten-Leseoperationen auf den Ähnlichkeitsindex. Diese Abfragen bleiben
bei einem Backend-Wechsel bestehen. Nur 3,41 % der Schreibbytes des ersten
Versuchs stecken in explizit als Metadaten markierten
Blockanforderungen. Entscheidend ist, wie lange kleine synchrone Operationen
eine ganze Gruppe fertiger Veröffentlichungen aufhalten. Für 20 % mehr
Durchsatz müssten im ersten Fenster netto 167 von 1.001 Sekunden entfallen.

## Wo XFS tatsächlich im Pfad liegt

1. **Nativer Veeam-Dienst im Container.** Das [Provisioning](../../packaging/veeam/provision.py)
   bindet einen Unterbaum des FastDup-Mounts ein. Der
   [prozessgebundene Adapter](../../packaging/veeam/reflink.c) vermittelt
   XFS-Fähigkeitsabfragen und übersetzt Clone-Aufrufe auf verwalteten Dateien in
   `copy_file_range`. Das ist ein experimenteller Kompatibilitätspfad ohne SMB.
   [Veeam beschreibt für Linux Fast Clone](https://helpcenter.veeam.com/docs/vbr/userguide/backup_repository_block_cloning.html)
   unter anderem XFS und Reflinks. Ein anderes internes Backend begründet weder
   eine Zertifizierung noch native XFS-Semantik an diesem Mount.
2. **FastDup als POSIX-Dateisystem.** Der [FUSE-Adapter](../../crates/fastdup-posix/src/fuse_adapter.rs)
   setzt für reguläre Dateien `FOPEN_DIRECT_IO` und maximal 1 MiB pro Write.
   Der [Linux-FUSE-Direktmodus](https://www.kernel.org/doc/html/latest/filesystems/fuse/fuse-io.html)
   umgeht dort den Seitencache. Sortierung pro Inode, Kopien, Locks, Clone,
   Immutability und der dauerhafte Namespace bleiben Aufgaben von FastDup.
   Sowohl `fsync` als auch der hier implementierte `flush` führen zu `Sync`.
   Ein Rohblock-Backend hinter FastDup spart keinen dieser FUSE-Aufrufe ein.
3. **Interne Objektablage.** Die [Appliance](../../crates/fastdup-appliance/src/bin/fastdup-durable-fuse.rs)
   verbindet `FsStorageIo` für Metadaten und kleine Dateien mit dem
   [io_uring-Publisher](../../crates/fastdup-io-uring/src/lib.rs) für DATA.
   Der [Direct-I/O-Code](../../crates/fastdup-store/src/direct_io.rs) verlangt XFS
   mit 4-KiB-Blöcken und prüft die Ausrichtung über `statx`. Dieser zweite
   Direktpfad reduziert bereits das Caching der Dateiinhalte.
   [O_DIRECT allein garantiert keine Dauerhaftigkeit](https://man7.org/linux/man-pages/man2/open.2.html).
   XFS verwaltet weiter Pfade, Inodes, freie Extents und sein
   [Metadatenjournal](https://docs.kernel.org/filesystems/xfs/xfs-delayed-logging-design.html).

**Stand des Arbeitsbaums einschließlich offener Änderungen.** Der DATA-Publisher
schreibt das bereits versiegelte Containerabbild, setzt die Länge, synchronisiert
die Datei, benennt sie ohne Überschreiben um und wartet auf die gemeinsame
Verzeichnissynchronisierung. Die bisherige Stichprobenlesung bei der normalen
Publikation entfällt im Arbeitsbaum. Für neue unveröffentlichte Objekte bündelt
der [Writer](../../crates/fastdup-store/src/immutable_write.rs) Schreibzugriffe.
Beim [Verdichten des Ähnlichkeitsindex](../../crates/fastdup-store/src/similarity_read.rs)
können zusammenhängende Lücken im Seitencache gemeinsam gelesen werden.
Die folgenden Werte stammen von RPM 50. Welche dieser Änderungen darin aktiv
waren, lässt sich aus den Aggregaten allein nicht feststellen.

## Was die beiden Active Fulls zeigen

Gleiche Test-Appliance, gleicher nativer Job, 4 MB Veeam-Blockgröße, FastDup
0.8.1-50. Für Versuch 1 und 3 wurden jeweils `window-8-112.json` und
`report.json` der Messungen von 00:14:46 und 00:56:17 UTC ausgewertet,
zusätzlich `cpu-profile.txt` des ersten. Beide Active Fulls wurden laut
Versuchsangabe bewusst per Veeam-API gestoppt (`result.isCanceled=true`).
Die Berichte zeigen `Failed` und jeweils null gemeldete FastDup-Lese-, Schreib-
und Integritätsfehler. Damit ist kein vollständiges Backup oder Restore belegt.

Jedes Fenster umfasst die Positionen 8 bis 112 GiB der Frontend-Schreibmenge,
also 104 GiB bei 106.496 Schreiboperationen und durchschnittlich 1 MiB pro
Operation. Die Fenstergrenzen sind interpoliert. Die Durchsätze beziehen sich
auf FastDup-Schreibbytes. Sie sind keine Veeam-Quell- oder Netzwerkraten.

| Größe im 104-GiB-Fenster | Versuch 1 | Versuch 3, stark dedupliziert |
|---|---:|---:|
| Dauer / Durchsatz | 1.000,65 s / 106,43 MiB/s | 142,35 s / 748,12 MiB/s |
| Neue Chunk-Bytes / Frontend-Bytes | 11,795 % | 0,428 % |
| Erfasste Container-Bytes / Frontend-Bytes | 2,647 % | 0,035 % |
| CPU-s/GiB insgesamt, davon System | 23,96 / 2,12 | 4,72 / 0,69 |
| Metadaten-Tier, Reads / Writes je GiB | 7.091 / 748 | 181 / 65 |
| DATA-Tier, Reads / Writes je GiB | 2.071 / 245 | 62 / 6 |
| Metadaten-Tier, gelesene / geschriebene MiB je GiB | 62,86 / 47,91 | 1,00 / 2,24 |
| DATA-Tier, gelesene / geschriebene MiB je GiB | 101,47 / 118,20 | 1,43 / 0,66 |
| Gerätezeit mit I/O, Metadaten / DATA | 22,9 % / 42,3 % | 12,5 % / 14,6 % |
| Write-Latenz p95 / p99, obere Histogrammgrenzen | 1 s / 5 s | 100 ms / 100 ms |

Die unterschiedliche Wiederverwendung verbietet einen Vorher-nachher-Schluss.
Der Faktor 7,03 beim Frontend-Durchsatz entstand mit XFS in beiden Läufen.
Die [Gerätezähler des Kernels](https://docs.kernel.org/admin-guide/iostats.html)
erfassen auch fremde I/O und parallele Arbeit. Die beiden Zeitanteile darf man
weder addieren noch als Wartezeit von FastDup lesen. Kurze Engpässe bleiben
möglich.

## Welche heute auf XFS anfallenden Kosten beim Backend-Wechsel bleiben

**CPU.** Im Profil des ersten Laufs ergeben die drei größten Zstd-Funktionen
zusammen 44,99 % der Samples, die größte LZ4-Funktion weitere 9,40 %.
Hinzu kommen Fingerprinting, Hashing, Speicherverwaltung und Kopien. Das
Profil ist ein Ausschnitt ohne belastbare Zuordnung der Kernel- und Wartezeit.
Ein Wechsel der Ablage lässt die Reduktionsarbeit weitgehend unverändert.

**FastDup-Metadaten.** Im ersten Fenster stehen rund 678.840 logische
Metadaten-Leseoperationen mit 6.240 MiB rund 737.465 Geräte-Reads mit
6.538 MiB gegenüber. Davon ordnet die [FastDup-Telemetrie](../../crates/fastdup-store/src/metadata_read_telemetry.rs)
672.237 logische Operationen dem Ähnlichkeitsindex zu, im dritten Fenster
16.287 von 16.858 (96,6 %). Im ersten Gesamtbericht forderten allein 854.872
Index-Lookups über bereits gehaltene Dateireferenzen im Mittel 4 KiB an.
Ein anderes Verzeichnislayout spart diese Seitenzugriffe nicht automatisch.
Die logischen und physischen Zähler liegen auf verschiedenen Ebenen.
Ihre Differenz isoliert keine XFS-Kosten.

**FastDup-Dateiformat.** Ein generisches Objekt mit 4 KiB Inhalt belegt
bereits im [FastDup-Format](../specs/aligned-storage-v1.md) 12 KiB Dateilänge.
Zwei weitere 4-KiB-Blöcke sichern die logische Länge. Diese 8 KiB sind
kein XFS-Journal. Native, ausgerichtete DATA-Container benötigen diese Hülle
nicht. Bei unveränderlichen Kleinobjekten könnte ein gemeinsamer, abgesicherter
Segmentkatalog die Einzelköpfe ersetzen. Das lässt sich auf XFS erproben.

**Publikation und Commit.** Die kumulierten Zeiten im ersten Fenster betragen
524,4 s für Ähnlichkeits-Lookups, 335,8 s für Manifestplanung, 194,0 s für das
Warten auf Publikationen und 18,5 s für den Metadaten-Commit. Im dritten sind
es 52,9 / 52,1 / 1,0 / 17,9 s. Die Phasen können sich überlappen oder
ineinander liegen. Die Wartezeit umfasst auch vorgelagerte Arbeit. Ebenso
wenig sind die 118,20 MiB DATA-Schreibvolumen abzüglich 27,11 MiB erfasster
Container je GiB ein XFS-Aufschlag. Der [Containerzähler](../../crates/fastdup-appliance/src/runtime_telemetry.rs)
stammt aus Checkpoints. Für die Differenz fehlen vollständige Schreibzähler
nach Objektklasse, Zeitpunkt, Wiederholung und Hintergrundarbeit.

## Wie groß ist der sichtbare Dateisystemanteil?

Die folgenden Histogramme gelten für die **gesamten beobachteten Versuche**
mit 174,472 bzw. 146,886 GiB Frontend-Schreibvolumen. Sie liegen nur für
diese Zeiträume vor. Aus [`block_rq_issue`](https://github.com/torvalds/linux/blob/v6.12/include/trace/events/block.h#L177-L240)
wurden auf beiden Tiers Treffer und jeweils `Treffer × Bytes` summiert.
`M` in [`rwbs`](https://codebrowser.dev/linux/linux/kernel/trace/blktrace.c.html#2188)
steht für `REQ_META`. Der Kernel markiert so Metadatenanforderungen auf der
Blockebene. Auch ein FastDup-Index auf dem Metadaten-Tier ist für das darunter
liegende Dateisystem gewöhnlicher Dateiinhalt.

| Blockanforderungen | Versuch 1 | Versuch 3 |
|---|---:|---:|
| 4-KiB-Reads auf dem Metadaten-Tier / alle Reads dort | 1.413.978 / 1.486.877 | 29.147 / 32.240 |
| Mit `M` markierte Reads auf beiden Tiers / alle Reads | 243 / 1.868.023 | 7 / 41.715 |
| Mit `M` markierte Writes / alle Writes | 71.300 / 178.105 (40,0 %) | 9.129 / 18.438 (49,5 %) |
| Mit `M` markierte Schreib-MiB / alle Schreib-MiB | 992,34 / 29.072,61 (3,41 %) | 146,05 / 673,79 (21,68 %) |
| Davon Metadaten-Tier / DATA in MiB | 890,29 / 102,05 | 134,13 / 11,92 |
| Markierte Schreib-MiB je GiB Frontend | 5,69 | 0,99 |

Ein hypothetischer vollständiger Wegfall **nur dieser markierten Writes**
würde im ersten Versuch 3,41 % der Schreibbytes sparen. Bei einem alleinigen
DATA-Umbau beträfe das 102,05 MiB oder 0,35 % aller Schreibbytes. Das spricht
für eine erste Untersuchung auf dem Metadaten-Tier. Auch dort kostet ein
eigener Katalog I/O. Die Markierung identifiziert weder sämtliche XFS-Arbeit
noch ausschließlich das Journal. Die vielen kleinen Writes können durch ihre
Reihenfolge stärker auf die Latenz wirken als auf das Volumen.

### Nachmessung mit zwei Kopien desselben Ausgangsbestands

Im späteren [Vergleich am nativen Veeam-Ziel](native-io-2026-12-30.md)
verwenden beide Softwarestände weiterhin XFS. Die folgenden Histogramme
decken die beiden gesamten 4-MB-Messläufe einschließlich Start und Auslauf
ab. Sie erfassen 246,5 und 247,0 GiB Frontend-Schreibdaten. Die Histogramme
melden keine verworfenen Einträge.

| Zähler | 0.8.1-50 | 0.8.1-52 |
|---|---:|---:|
| 4-KiB-Leseanforderungen auf der Metadatenplatte | 746.840 | 399.873 |
| Schreibanforderungen auf beiden Geräten | 77.661 | 54.890 |
| Davon mit `REQ_META` markiert | 32.986 | 26.311 |
| Anteil dieser Anforderungen an den Schreibbytes | 3,82 % | 3,20 % |
| XFS-Aufrufe für direktes Schreiben in DATA-Container | 6.325 | 2.753 |
| Dafür beobachtete Container-Inodes am Laufende | 1.492 | 1.489 |

Die XFS-Tracepoints zählen Aufrufe einschließlich möglicher Wiederholungen.
Die Zuordnung der Inodes zur Endung `.fdc` erfolgt am Ende des Laufs.
Zwischenzeitlich gelöschte Dateien lassen sich so nicht immer zuordnen.
Die Gerätezähler hier messen ausgegebene Anforderungen. Der zeitlich
abgegrenzte Leistungsvergleich verwendet dagegen abgeschlossene Vorgänge
je GiB. Ein Teil der kleinen Schreibanforderungen entfällt bereits durch
gebündelte Veröffentlichungen auf XFS. Wie groß der zusätzliche Effekt
eines Rohblockgeräts wäre, bleibt offen.

## Welchen Durchsatz könnte man gewinnen?

**Reine CPU-Szenarien.** Die Systemzeit des Prozesses macht im Fenster
220,07 von 2.491,74 CPU-s (8,83 %) und 71,95 von 490,47 CPU-s (14,67 %) aus.
Sie umfasst auch FUSE und sonstige Systemaufrufe. Wenn die CPU allein limitiert
und ein Umbau ein Viertel dieser Systemzeit erspart, steigt die rechnerische
Kapazität bei konstantem CPU-Budget um 2,3 % bzw. 3,8 %. Selbst bei Wegfall
der gesamten Prozess-Systemzeit wären es in diesem Modell 9,7 % bzw. 17,2 %.
Andere Kernel-Threads, eingesparte Benutzerzeit und blockierendes Warten
liegen außerhalb dieser Rechnung.

**Szenarien für die Laufzeit.** Sei `f` der nach allen Zusatzkosten tatsächlich
eingesparte Anteil der verstrichenen Zeit. Bei gleichem Volumen ist der Faktor
`1 / (1 − f)`. Die Tabelle ist eine Sensitivitätsrechnung ohne gemessenen
XFS-Zeitanteil. Ein zusätzlicher Katalog oder mehr GC kann den Durchsatz auch
senken.

| Eingesparte Zeit | Mehr Durchsatz | Versuch 1 in MiB/s | Versuch 3 in MiB/s |
|---|---:|---:|---:|
| 0 % | 0 % | 106,4 | 748,1 |
| 1 % | 1,0 % | 107,5 | 755,7 |
| 5 % | 5,3 % | 112,0 | 787,5 |
| 10 % | 11,1 % | 118,3 | 831,2 |
| 16⅔ % | 20,0 % | 127,7 | 897,7 |

Für **20 % mehr Durchsatz** müsste der neue Pfad netto 166,8 bzw. 23,7 s
pro 104 GiB einsparen. Selbst die vollständige Beseitigung der erfassten
18,5 bzw. 17,9 s Metadaten-Commitzeit allein würde dafür nicht reichen.
Ein solcher Gewinn setzt weitere Einsparungen etwa bei blockierenden
Publikationen oder Indexzugriffen voraus. Die CPU- und Laufzeitszenarien
dürfen nicht summiert werden.

## Optionen und Aufwand

Grobe Planungsschätzungen in Personenmonaten für ein mit FastDup vertrautes
Team. Sie gelten für die jeweils beschriebene Ausbaustufe, schließen die
Entwicklung von Tests ein und sind keine gemessenen Lieferzeiten.

| Variante | Was sie ändern kann | Geschätzter Aufwand und Hauptrisiko |
|---|---|---|
| XFS mit bestehendem Direct I/O | Weniger Indexseiten anfordern, benachbarte Lücken bündeln, Publikation und Sync messen | 0,5–1,5 für Messung und gezielte Anpassungen. Mehr gelesene Bytes durch zu große Batches prüfen. |
| Segmentdateien auf XFS | Viele unveränderliche Objekte pro vorab reservierter Datei. Weniger Inodes, Renames und Verzeichnis-Syncs je Objekt. | 1–3 für einen isolierten Prototyp, grob 6–12 bis zu einem migrierbaren Backend mit Recovery und GC. Zusätzliche Katalogzugriffe und Kopieren lebender Objekte. |
| Gleiches Segmentformat auf Rohblockgerät | Auch die verbleibende XFS-Extentverwaltung und das Journal der Segmente entfallen. FUSE und FastDup bleiben. | Zusätzlich grob 6–12 für Gerätebindung, freien Speicher, Reserven, Wiederanlauf, Reparatur und Betrieb. Fehler können den ganzen Pool betreffen. |
| Eigenes vollständiges Linux-Dateisystem | Nur bei Ersatz des Frontends wäre auch der FUSE-Übergang vermeidbar. | Größenordnung mehrerer Personenjahre plus laufende Kernelpflege. POSIX, Nebenläufigkeit, Clone, Immutability und Absturzfälle wären erneut zu qualifizieren. |

Für einen ersten [`StorageIo`-Prototyp](../../crates/fastdup-store/src/lib.rs)
eignen sich unveränderliche Indexdateien, sofern die Messung viele teure
Publikationen dort bestätigt. Veränderliche WAL-Slots bleiben zunächst auf
XFS. Ein versionierter Katalog ordnet Objektname und Generation einem Segment,
Offset und einer Länge zu. `publish_noreplace`, Aufzählung, atomare Sichtbarkeit
und `sync_root` müssen dieselben Zusagen machen wie heute. Die gegenwärtige
`ImmutableFileLease` bindet eine Datei. Für Teilbereiche braucht es eine
gleichwertige, gegen Wiederverwendung gesicherte Lesereferenz. Ein Rückfall
auf Einzellesungen würde den Vergleich verzerren. Auch Wartung, Scrub und
Recovery öffnen heute explizit `FsStorageIo`.

## Welche Garantien erhalten bleiben müssen

- **Dauerhaftigkeit.** Heute folgen auf den Datei-Sync die
  [Umbenennung ohne Ersetzen](https://man7.org/linux/man-pages/man2/rename.2.html)
  und ein [eigener Verzeichnis-Sync](https://man7.org/linux/man-pages/man2/fsync.2.html).
  In Segmenten müssen zuerst die referenzierten Bytes, dann ihre Zuordnung
  dauerhaft sein. Jede gemeinsam bestätigte Gruppe darf nur die vor ihrer
  Barriere erfassten Objekte umfassen. Der [Checkpoint](../../crates/fastdup-appliance/src/checkpoint.rs)
  wartet auf die zugehörigen Publikationen und die Exact-Aktivierung.
  Erst nach dauerhaften Abhängigkeiten und Manifesten darf der synchronisierte
  [Commit-Slot](../specs/metadata-generation-v1.md#namespace-generation-commit)
  die neue Generation bestätigen. Die Reihenfolge gilt über beide Tiers.
- **Flush und Fehler.** Beide Berichte zählen null Geräte-Flushes.
  Linux kann [Flushes zusammenfassen](https://docs.kernel.org/admin-guide/iostats.html)
  oder abhängig von Cache und Gerät [Preflush und FUA unterschiedlich umsetzen](https://docs.kernel.org/block/writeback_cache_control.html).
  Null beweist weder fehlende Synchronisierung noch Stromausfallsicherheit.
  Für Rohblockbetrieb muss die ganze Gerätekette bestätigte Schreibvorgänge
  über einen Stromausfall erhalten. Nach fehlgeschlagener oder unklarer
  Synchronisierung keine Erfolgsmeldung.
- **Wiederanlauf und GC.** Eindeutige Poolbindung und exklusiven Writer
  erhalten. Prüfsummen, monotone Generationen, redundante Katalogwurzeln
  und begrenztes Wiederabspielen müssen abgerissene Schreibvorgänge erkennen.
  Eine bestätigte Generation darf nie auf ein nur teilweise publiziertes
  Objekt zeigen. GC darf Segmente erst nach unabhängiger Prüfung der Kopie,
  dauerhafter Umschaltung und Freigabe aller alten Lesereferenzen recyceln.
  Auch Clone-Abhängigkeiten, aufbewahrte Generationen, Wiederherstellbarkeit
  bei Platzmangel und Reserveplatz für das Umkopieren gehören zum Test.
  Maßstab sind [Container-Recovery](../specs/container-store-v1.md) und
  die [Regeln für unabhängige Leseprüfungen](../specs/aligned-storage-v1.md).

## Nächster entscheidender Vergleich

1. **Zuerst XFS im aktuellen Build vermessen.** Je Tier und je GiB sowie je
   bestätigtem Commit `xfs_file_direct_read` und `xfs_file_direct_write` nach
   Anforderungsgröße sowie
   `xfs_create`, `xfs_rename`, `xfs_remove`, `xfs_file_fsync`, `xfs_dir_fsync`
   und `xlog_iclog_write` zählen. Die [Direct-I/O-Ereignisse](https://github.com/torvalds/linux/blob/v6.12/fs/xfs/xfs_trace.h#L1352-L1386)
   beschreiben angeforderte Bytes. Eine [Sync-Anforderung](https://codebrowser.dev/linux/linux/fs/xfs/xfs_file.c.html#135)
   kann auf bereits laufende Arbeit treffen. Das [Journalereignis](https://codebrowser.dev/linux/linux/fs/xfs/xfs_trace.h.html#4968)
   zählt Logpuffer, sein Offset liefert keine exakte physische Schreibmenge.
   Create, Rename und Remove zeigen, wie häufig sich der Namespace ändert.
   Die Zähler allein liefern weder Erfolg noch Dauer.
2. **Den kritischen Pfad bestimmen.** Aufruf und Abschluss von Datei- und
   Verzeichnis-Sync einschließlich io_uring mit Block-Issue/Completion,
   FUSE-Sync, Publikationsgruppen und zuletzt wartendem Commit verknüpfen.
   Wartezeiten ohne Überlappungen auswerten, Kernel- und Benutzer-CPU getrennt
   profilieren. Viele 4-KiB-Lookups bei wenig Journalwartezeit sprechen für
   Indexoptimierung. Häufige blockierende Syncs pro kleinem Objekt sprechen
   für den Segmentversuch.
3. **Varianten trennen.** A misst Einzeldateien auf XFS, B dieselbe
   Objektfolge in Segmentdateien auf XFS und C gegebenenfalls dasselbe
   Segmentformat mit denselben Barrieren auf einem isolierten Testgerät.
   A gegen B misst die Layoutänderung, B gegen C den Restnutzen ohne XFS.
   Dieselben Writes und Syncs direkt am Namespace und durch FUSE wiederzugeben
   grenzt den Frontend-Anteil ein. Ein Veeam-Repository direkt auf XFS
   erlaubt einen Vergleich der Gesamtsysteme. Dabei entfällt auch die
   FastDup-Reduktion und der Platzbedarf ändert sich.
4. **Gleiches Ausgangsbild und echte Abnahme.** Pro Variante mindestens drei
   gepaarte Wiederholungen in wechselnder Reihenfolge mit identischem
   Quellstand, reproduzierbar zurückgesetztem Repository, gleicher
   Parallelität, CPU- und RAM-Grenze. Hoher Neuanteil und starke
   Wiederverwendung sowie kalte und warme Caches getrennt ausweisen.
   Median und Streuung für MiB/s, CPU-s/GiB, Geräte-I/O/GiB, Sync-p95/p99,
   Platzverbrauch nach GC und Restore-Durchsatz berichten. Bei kleiner
   Differenz gegenüber der Streuung weitere Paare messen.
   Vollständigen Active Full, Folgesicherung, synthetischen Clone,
   unabhängigen Restore mit Inhaltsprüfung, Scrub und Wiederanlauf nach
   gezielten Fehlern an jeder Barriere einschließlich Stromverlust verlangen.

**Entscheidungsvorschlag.** Ein Rohblock-Backend erst weiterverfolgen, wenn C
gegenüber B bei gleicher Haltbarkeit reproduzierbar mindestens 10 % mehr
Durchsatz oder eine zuvor festgelegte, betrieblich relevante Verbesserung der
Sync-p99 bringt und Restore, GC und Wiederanlauf bestehen. Die 10 % sind eine
vorgeschlagene Investitionsschwelle. Die beiden bisherigen Läufe liefern
keinen Schätzwert für den Vergleich B gegen C.
