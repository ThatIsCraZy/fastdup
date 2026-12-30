# fastdup

<p align="center">
  <strong>Weniger Speicher für dieselben Dateien. Eine Storage-Appliance in Rust für x86-64, im Browser verwaltet.</strong>
</p>

<p align="center">
  <a href="README.md">English</a> · Deutsch
</p>

<p align="center">
  <a href="https://github.com/ThatIsCraZy/fastdup/releases/latest"><img alt="Aktuelle Version" src="https://img.shields.io/github/v/release/ThatIsCraZy/fastdup"></a>
  <a href="LICENSE"><img alt="Apache-2.0-Lizenz" src="https://img.shields.io/badge/license-Apache--2.0-blue.svg"></a>
  <img alt="Rocky Linux 10 x86-64" src="https://img.shields.io/badge/platform-Rocky%20Linux%2010%20x86--64-lightgrey">
</p>

<p align="center">
  <strong><a href="https://github.com/ThatIsCraZy/fastdup/releases/download/v0.8.1/fastdup-0.8.1-1.el10.x86_64.rpm">RPM herunterladen</a></strong>
  · <a href="https://thatiscrazy.github.io/fastdup/">Produktseite</a>
  · <a href="https://github.com/ThatIsCraZy/fastdup/releases/tag/v0.8.1">Release-Informationen</a>
</p>

fastdup ist eine experimentelle, softwaredefinierte Single-Node-
Storage-Appliance für Linux. Ein RPM auf geeigneter x86-64-Hardware, getrennte
Metadata- und DATA-Tiers, und schon stehen normale Dateien und Verzeichnisse
über FUSE und SMB/Samba bereit. Eine mehrstufige Reduction-Pipeline und ein
optimierter Rust-Datenpfad zielen auf hohen Durchsatz; die eingebettete
HTTPS-WebUI hält die Administration einfach.

> [!WARNING]
> fastdup ist ein Forschungsprototyp und kein produktionsreifes Backup-Produkt.
> Verwende es nicht als einzige Kopie wichtiger Daten. Die aktuellen Grenzen
> sind weiter unten aufgeführt.

## Aktueller Entwicklungsstand · 30. Dezember 2026

Auf `main` kann Veeam direkt in ein **Linux-Repository im Systemcontainer**
schreiben. Die WebUI richtet es unter `/repository` ein. Die Integration ist
experimentell. Der [öffentliche Download](https://github.com/ThatIsCraZy/fastdup/releases/tag/v0.8.1)
bleibt bei **v0.8.1 / RPM 0.8.1-1** vom 19. September. R56 bis R64 sind
Entwicklungsstände.

FastDup behält bereits geprüfte Indexseiten im RAM und begrenzt, wie viel
davon ein großer sequenzieller Lesezugriff verdrängen kann. Wenn die
Veeam-Transportprozesse starten, gibt der Cache für Nutzdaten Speicher frei.
Gebündelte Indexabfragen sparen kleine Lesezugriffe. Prüfsummen, XFS und das
Datenträgerformat bleiben erhalten.

### Messungen am nativen Veeam-Repository

| Messung auf einer Test-Appliance | Vergleich | Ergebnis |
| --- | --- | ---: |
| Lesen und Schreiben auf beiden Volumes je geschriebenem GiB | R57 → R63 | 484,8 → 308,3 I/Os (−36,4 %) |
| Davon Schreibvorgänge je GiB | R57 → R63 | 51,0 → 44,2 (−13,3 %) |
| Vollständiges Rücklesen derselben acht VBK-Dateien | R56 → R64 | 330,0 → 378,5 MiB/s (+14,7 %) |

Die ersten beiden Zeilen vergleichen den Abschnitt von 8 bis 272 GiB zweier
Active Fulls mit jeweils rund 0,63 % neuen Daten. Fünf Active Fulls mit je
acht Aufgaben und 4 MB Blockgröße liefen am Nachmittag erfolgreich durch.
Die beiden R64-Läufe erreichten am FastDup-Mount 732,5 und 698,1 MiB/s.
Der Anteil neuer Daten und der Cache-Zustand variierten zwischen den Läufen.

Beim Rücklesen über den Mount stimmten alle acht SHA-256-Prüfsummen für
295,61 GiB mit der Referenz überein. Ein VM-Restore war kein Teil des Tests.
Alle 40 neuen VBK-Dateien vom Nachmittag trugen das Immutable-Attribut. Den
acht Dateien vom Morgen fehlte es nach einer Veeam-Zeitsprungwarnung weiterhin.

- [Cache, Gerätezugriffe und Löschschutz](docs/testing/native-cache-2026-12-30.md) ·
  [Veeam-Blockgrößen von 512 KB bis 4 MB](docs/testing/native-io-2026-12-30.md) ·
  [Bewertung von XFS](docs/testing/xfs-vs-block-store-2026-12-30.md)
- [Einrichtung und Betrieb](docs/operations/veeam-service-container.md) ·
  [Fast Clone und Backup Validator](docs/testing/veeam-service-container-2026-09-20.md)
- [Parallele Commit-Planung](docs/testing/commit-similarity-batch-2026-10-23.md) ·
  [Gebündelte Indexabfragen beim Scrub](docs/testing/scrub-metadata-reads-2026-10-23.md)

**Vor einem Downgrade beachten** — Das Similarity-Profil v3 findet Kandidaten
über verschiedene Chunk-Längen hinweg. Ältere Programme ohne v3-Unterstützung
können diese Indexfamilien auch bei gleicher Versionsnummer 0.8.1 nicht lesen.

## Neu in v0.8.1 · 19. September 2026

- **Ein warmer Cache schrumpft nicht mehr zwischen zwei Jobs.** Das gemeinsame
  Speicherbudget bewertete jeden Cache-Pool nach Treffern, Fehlzugriffen und
  Verdrängungen. Zwischen zwei Backup-Jobs werden die Zähler still, die Bewertung
  verfällt, und das Ziel fiel auf das zurück, was gerade resident war — der
  nächste Job startete also gegen einen kalten Cache, den die Appliance bereits
  verdient hatte und hätte halten können. Eine reine Trefferphase hatte denselben
  Effekt: Klassenobergrenzen sanken unter die Residency, der Cache verdrängte
  brauchbare Einträge und erzeugte damit genau die Fehlzugriffe, die die
  Bewertung nicht gesehen hatte. Ein plattengestützter Pool behält sein
  zugeteiltes Ziel jetzt aus Headroom, den kein anderer Pool will. Ein
  ungenutztes Ziel wächst dadurch nie, bei echter Konkurrenz wird sofort
  abgegeben, und unter harter Speicherknappheit entfällt die Rückhaltung ganz.

Keine Formatänderung: v0.8.1 liest und schreibt dasselbe Epoch-3-Repository wie
v0.8.0, ein Upgrade von v0.8.0 erfordert keine Repository-Arbeit.

[Release-Details v0.8.1](docs/releases/v0.8.1.md) · RPM-Version **0.8.1-1**.

## Neu in v0.8.0 · 19. September 2026

> [!IMPORTANT]
> **Repository-Format-Epoch 3. Bestehende Pools werden nicht migriert.** Ein von
> 0.7.x geschriebenes Repository wird beim Mount abgelehnt, nicht konvertiert.
> Plane Re-Provisionierung und erneutes Einlesen, bevor du 0.8.0 auf einer
> Appliance mit noch benötigten Daten installierst.

- **Veeam-Backup über SMB ist auf der Test-Appliance bestätigt.** Fünf
  aufeinanderfolgende VMware-Sessions von Veeam Backup & Replication endeten mit
  Ergebnis `Success`. In der detailliert erfassten Session waren alle acht Tasks
  erfolgreich, Veeam meldete durchgehend das Target als Bottleneck, 283,4 GiB
  übertragen in einem Task-Fenster von 465,8 s, 74.710 SMB-Writes, 768 Flushes
  und 803 Closes ohne einen einzigen Fehler.
- **SMB Fast Clone ist bestätigt** mit der 4-KiB-Clone-Geometrie aus v0.7.1:
  ausgerichtete Clones, Teil-Clone-Längen und aufeinanderfolgende Clones auf
  dieselbe Quelle.
- **Ingest verliert keinen Durchsatz mehr über die Laufzeit.** Drei sich
  überlagernde Defekte — ein Commit Cut, der auf die Mutation-Admission-Fence
  wartete, derselbe Cut, der danach am Pending-Region-Gate wartete, und ein
  Pending-Region-Ledger, das rund ein Drittel jedes eingelesenen Bytes verlor —
  machten den Schreibpfad unter Dauerlast monoton langsamer. Steady-State-Dedup-
  Ingest auf einem gealterten Pool: von 61 MB/s und fallend auf 224–256 MB/s und
  stabil; `freeze` von 5.001 ms auf 0,93 ms pro Generation (ADR 0096, 0097, 0098).
- **Der Namespace wird als inhaltsadressierter Baum veröffentlicht**, aus
  Record-Range-Shards, deren Grenzen allein aus den Record-Keys folgen. Eine
  geänderte Inode ersetzt genau einen Shard, statt den gesamten Namespace neu zu
  veröffentlichen; `encode_graph` bei 120.000 Einträgen von 29,3 ms auf 13,7 ms
  (ADR 0095). Das ist der Grund für Format-Epoch 3.
- **Mount-Audits sind begrenzt.** Similarity- und Exact-Index-Runs werden in
  256-KiB-Range-Reads geprüft statt mit einem 4-KiB-Direct-I/O-Read pro Seite.
  Das entfernt ein 22 Sekunden langes, single-threaded Audit vor jedem Mount:
  22 s → 3 s.
- **Ein hängengebliebener Job legt nicht mehr alle Repository-Aktionen lahm.**
  Offene Jobs werden beim Start der Control Plane beendet, verwaiste Jobs
  innerhalb eines Sampler-Ticks geschlossen — beides über exakte Prüfungen statt
  Timeouts, damit ein langer Offline-Scrub nie abgeräumt wird.

Das ist eine auf einer Appliance gemessene, funktionierende Konfiguration. Es
ist **keine** Veeam-zertifizierte oder Veeam-qualifizierte Integration und
enthält keine Support-Zusage und keine Performance-SLA. Die unter dem aktuellen
Entwicklungsstand beschriebene Linux-Repository-Integration ist nicht Teil
dieses Release.

Workspace-Suite: 1.111 Tests bestanden, 0 fehlgeschlagen.

[Release-Details v0.8.0](docs/releases/v0.8.md) · RPM-Version **0.8.0-1**.
[Veeam-Backup-Prüfung](docs/testing/veeam-backup-2026-09-19.md) ·
[Fast-Clone-Prüfung](docs/testing/veeam-consecutive-clones-2026-09-09.md).

## Neu in v0.7.4 · 12. September 2026

- Fehlende Exact-Index-Hinweise verwenden jetzt den kompakten Recovery Index
  jedes Containers und prüfen nur benötigte Records und unabhängige Bases. Ein
  vollständiger Scrub prüft weiterhin komplette Container.
- Der Repository-Zustand folgt dem FUSE-Mount und dem systemd-Dienst. Fehlende
  Telemetrie und normale Schreib-Backpressure melden keinen falschen Ausfall
  mehr; bestätigte Prozess- und Integritätsfehler bleiben gespeichert.
- Ein begrenzter Hintergrund-Worker gibt freie glibc-Arena-Seiten zurück, wenn
  Allocator-Reserve noch anonymes RSS belegt. Er verwirft weder aktive Objekte
  noch Cache-Einträge; Allocator-Nutzung und Trims erscheinen in der Telemetrie.
- Laufwerksaktivität und Storage-Übersicht zeigen gemessene Lese-/Schreib-IOPS
  neben MB/s. Eine fehlende Messung bleibt von null Aktivität unterscheidbar.

Die Fallback-Read-Regression liest für ihr 8-KiB-Ziel keine vollständigen
Container-Nutzdaten und fordert 50.560 Bytes über begrenzte Reads an. Im
synthetischen Allocator-A/B sank das gehaltene RSS um rund 96 %. Beide Ergebnisse
sind keine Ende-zu-Ende-Veeam-Messung; v0.7.4 war beim Erstellen dieser Hinweise
noch nicht auf der Test-Appliance vermessen.

[Release-Details v0.7.4](docs/releases/v0.7.4.md) · RPM-Version **0.7.4-1**.
[Fallback-Read-Prüfung](docs/testing/bounded-fallback-reads-2026-09-12.md) ·
[Status- und Allocator-Prüfung](docs/testing/runtime-health-and-allocator-2026-09-12.md).

## Neu in v0.7.3 · 9. September 2026

- Verified Read hält seltener wiederverwendete Nutzdaten unabhängig mit LZ4
  komprimiert, wenn das RAM spart. Häufig genutzte Daten können dekomprimiert
  bleiben; beide Darstellungen teilen sich das adaptive Cache-Budget.
- Die Telemetrie zeigt direkt und komprimiert belegtes RAM, enthaltene Nutzdaten,
  Speicherersparnis, Codec-Kosten und den begrenzten Arbeitsspeicher der Codecs.
- Behebt den Metadata-GC-Absturz beim erneuten Veröffentlichen gleicher Inhalte
  nach einer gleichzeitigen Pin-Freigabe oder unterbrochenen exakten Sammlung.
- Runtime-Ausfälle und pausierte Schreibzugriffe bleiben in der Top-Leiste
  sichtbar. Ein erreichbarer Agent gilt nicht mehr als gesundes Repository;
  fehlende Runtime-Messpunkte verwerfen alte Durchsatzwerte.
- Nach einem Crash bereinigt der Start einen getrennten FUSE-Mount unter der
  Repository-Sperre und führt anschließend die normale Recovery aus.

[Release-Details v0.7.3](docs/releases/v0.7.3.md) · RPM-Version **0.7.3-1**.
[Cache-Prüfungen](docs/testing/compressed-read-cache-2026-09-09.md) ·
[Crash- und Statusprüfungen](docs/testing/metadata-gc-crash-2026-09-09.md).

## Neu in v0.7.2 · 9. September 2026

- Geprüfte Manifest-Knoten werden im gemeinsamen RAM-Budget wiederverwendet.
  Fast Clone vermeidet dadurch wiederholte Metadaten-Reads und Prüfungen.
- Samba verarbeitet unabhängige Clones parallel, mit begrenzter Warteschlange,
  geordneten Konflikten und CLOSE-Schutz für Quelle und Ziel.
- Enthält die Korrekturen für bytegenaue Veeam-Clone-Folgen, auch 7.168 und
  5.120 Bytes sowie ungerade Offsets und Längen.
- Die Gesamtreduktion verwendet aktuelle logische Belegung geteilt durch
  belegte Bytes auf DATA und Metadata. Fehlende Messungen bleiben erkennbar.
- Die Telemetrie zeigt Manifest Nodes, Cache-Wirkung und Lesevermeidung
  übersichtlich in eigenen Bereichen, einschließlich Fünf-Minuten-Zählern.

[Release-Details v0.7.2](docs/releases/v0.7.2.md) · RPM-Version **0.7.2-1**.

## Neu in v0.7.1 · 9. September 2026

- Veeams 8-KiB-Block-Clones funktionieren mit durchgehend 4 KiB SMB-Ausrichtung;
  aktivierte Integrity-Kennungen bestehender Backups bleiben kompatibel.
- Similarity-Sketches und gelernter Nutzen filtern unrentable kalte Basis-Reads.
  Stichproben und verifizierte RAM-Treffer bleiben möglich.
- **GC & Reduction** zeigt übersprungene Kandidaten, Backend-Leseversuche,
  Stichproben und Versuche mit zusätzlichem Gewinn.

[Release-Details v0.7.1](docs/releases/v0.7.1.md) · RPM-Version **0.7.1-1**.

## Neu in v0.7 · 7. September 2026

- Initialisierte Repositories zeigen unter **Laufwerke** logische und physische
  Belegung sowie Metadata-/DATA-Zuordnung und aktuelle Datenträger-I/O.
- Cache-Trefferraten lassen sich zwischen **Letzte 5 Minuten** und **Gesamt seit
  Mount** umschalten. Historische Messpunkte behalten das jeweilige Zeitfenster.
- Schneller Mount aus committed Metadaten; die DATA-Prüfung läuft im Hintergrund.
- Unterbrochene Scrubs übernehmen dauerhaft gespeicherte vollständige Prüfungen,
  prüfen aktuelle Container und Basisabhängigkeiten und setzen den Durchlauf fort.

[Release-Notes v0.7](docs/releases/v0.7.md) · RPM-Version **0.7.0-1**.

## Neu in v0.6.4 · 6. September 2026

Freier Share-Speicher entspricht jetzt der Quota abzüglich logisch belegter
Bytes. Leere Shares erscheinen nicht mehr durch die physische Poolgröße belegt.
Verschachtelte SMB-Verzeichnisse (unter anderem VeeamZIP) funktionieren auch
für Gastzugriff. AVX-512 wird mit CPU-Erkennung und AVX2-/Skalar-Fallback genutzt.

Gast- und authentifizierter SMB-Zugriff verwenden eine eigene Dienstidentität
und die notwendige SELinux-FUSE-Freigabe. Unter **Einstellungen → SMB-Benutzer**
einen Benutzer mit Passwort anlegen und anschließend in der Freigabe erlauben.
WebUI- und Linux-Passwörter sind keine SMB-Zugangsdaten. Windows kann Gastzugriff
per Richtlinie blockieren; dafür einen eigenen SMB-Benutzer verwenden.

Das Laufwerksinventar lädt direkt nach Login und initialem Passwortwechsel.
Auf kleinen Metadata-Volumes wird ein zu großes Small-File-Limit automatisch
reduziert. Eine Warnung zeigt angefordertes und wirksames Limit an; die
Metadata-Reserve bleibt geschützt. Siehe [Release-Notes](docs/releases/v0.6.4.md).

## Neu in v0.6.1 · 6. September 2026

Dieses Patch-Release optimiert Ingest und Reads, erhält Rechunk-Arbeit und behebt
verlorene Shutdown-Signale sowie die Behandlung von Metadata-I/O-Fehlern beim
Commit-Abschluss und bei fallocate. Siehe [Release-Notes](docs/releases/v0.6.1.md)
und [Crash-Konsistenz-Ergebnisse](docs/research/crash-consistency-round-2026-09-06.md).

Der Quellstand unterstützt **permanente Online-Similarity**: Neue,
unabhängig dekodierbare Chunks werden im laufenden Mount zu möglichen
Kompressionsbasen, ohne Offline-Rebuild. Advanced Reduction lässt sich je
SMB-Freigabe ausschalten, einschalten oder vom Repository erben. Neue
WebUI-Freigaben starten mit ausgeschaltetem Advanced-Pfad. Bereits gespeicherte
abhängige Daten bleiben auch nach dem Abschalten lesbar.

Im Datenpfad kommen begrenzte parallele Chunk-Vorbereitung, weniger
Lesepuffer-Kopien und feinere Dateisperren hinzu. Die Telemetrie aggregiert
Historien jetzt mit begrenztem Speicherbedarf, damit die Verwaltung erreichbar
bleibt. Nachweise: [Online-Similarity](docs/benchmarks/online-similarity-share-policy-2026-09-05.md),
[Aktuelle SMB-Messungen](docs/benchmarks/smb-v0.6.1-2026-09-06.md)
und [Control Plane](docs/benchmarks/control-plane-memory-2026-09-05.md).

Das Release v0.6.1 enthält Paketversion **0.6.1** für Rocky Linux 10 x86-64.
Die folgenden Benchmarks dokumentieren die Entwicklungsbuilds auf dem Weg
zu diesem Release; Binary-Hashes und Messgrenzen stehen im jeweiligen Bericht.

## Gemessener Durchsatz und Speicherbedarf

Die [aktuellen Veeam-Messungen](docs/testing/native-cache-2026-12-30.md)
betreffen das native Linux-Repository. Die folgenden älteren Versuche zeigen,
wie die Reduktionsverfahren bei ISO-Uploads über SMB und Linux-Archiven abschneiden.

| Workload | Normale Reduktion | Advanced Reduction |
| --- | ---: | ---: |
| Drei identische ISO-Uploads über SMB, medianer Durchsatz | **1.489,4 MiB/s** | **1.313,6 MiB/s** |
| Dieselbe SMB-Serie, Ersparnis inklusive Metadaten | **67,828 %** | **67,913 %** |
| 50 Linux-6.12-TAR-Versionen, gesamtes Repository | **10,93 GiB** | **3,02 GiB** |
| Derselbe Linux-Korpus, gesamter Reduktionsfaktor | **6,59:1** | **23,84:1** |
| Derselbe Linux-Korpus, Copy+fsync-Durchsatz | **202,48 MiB/s** | **116,92 MiB/s** |

**SMB v0.6.1 (6. September 2026):** Mediane aus drei Läufen je Modus mit
zehn vCPUs, getrennten XFS-Tiers für Metadata und DATA sowie Loopback ohne Signing
und Verschlüsselung. Jeder Lauf lädt dieselbe Rocky-ISO dreimal nacheinander auf
ein frisches Repository. Die Speicherbelegung wird nach 12 Sekunden bei drei
noch vorhandenen Dateien gemessen. Advanced ist hier **11,8 % langsamer** und
spart zusätzlich **5,0 MiB**; identische Kopien profitieren hauptsächlich von
Exact Dedup. Maximal beobachtetes RSS: **542,0 / 655,4 MiB** (Normal / Advanced).
Alle sechs Läufe bestanden ohne Daemon-Swap und mit erfolgreichem Cleanup;
ein vollständiger Hash-Readback wurde nicht durchgeführt.
[Aufbau und alle sechs Läufe](docs/benchmarks/smb-v0.6.1-2026-09-06.md).

**Online-Similarity:** 72,05 GiB unkomprimierte TAR-Streams von Linux
6.12.1–6.12.50, zwei frische Repositories und ein durchgehender Mount je Modus.
Advanced Reduction benötigte **72,35 % weniger Gesamtplatz**, bei **42,25 %
geringerem Schreibdurchsatz**. Gemessen wurden Allokation und Schreibabschluss
ohne Ziel-Readbacks. Dieser Lauf verwendet einen früheren Entwicklungsbuild
als die obige SMB-Serie.
[Vollständiger A/B-Nachweis](docs/benchmarks/linux-6.12-online-similarity-2026-09-05.md).

Die passende Policy hängt vom Datenbestand ab: Identische Kopien profitieren
vor allem von Exact Dedup; ähnliche, veränderte Versionen können mit Advanced
Reduction deutlich kleiner werden. Die Werte sind host- und workloadspezifisch,
keine SLA und keine Zusage für Netzwerkdurchsatz. Der ältere synthetische
50-ISO-Test bleibt separat dokumentiert:
[46,87:1 inklusive Metadaten mit vollständigem BLAKE3-Readback](docs/benchmarks/iso50-live-reduction-2026-09-02.md).

## Reduktion beim Schreiben

Standardmäßig kombiniert fastdup SeqCDC Content-Defined Chunking,
BLAKE3-geprüfte Exact Dedup, Sparse-HOLE- und Constant-Byte-FILL-Extents sowie
adaptive, gruppierte RAW/Zstd-Kompression. `copy_file_range` unterstützt
Metadata Fast Clone. Optional prüft Advanced Reduction `ZSTD_PREFIX` und
Sparse-XOR gegen verifizierte, unabhängig dekodierbare Basen. Die maximale
Abhängigkeitstiefe ist eins. Der permanente Online-Index ist neu aufbaubare
Beschleunigung; fehlende Kandidaten kosten eine Optimierungsmöglichkeit,
ändern aber keine Dateiinhalte.

Inhaltsidentifizierte Zstd-Dictionaries bleiben Forschung. Similarity-Reorder
wurde zugunsten der Restore-Lokalität verworfen.

## Warum Rust

Storage-Kern und Management-Dienste von fastdup sind in Rust geschrieben.
Safe Rust verhindert ganze Klassen von Speicherfehlern wie Zugriffe auf
freigegebenen Speicher oder außerhalb von Puffergrenzen. Das reduziert eine
wesentliche Ursache von Sicherheitslücken in C/C++-Systemen. Google berichtete
im November 2025 für Android eine **über 1.000-fach geringere Dichte an
Speichersicherheitslücken** im Rust-Code gegenüber seinem historischen
C/C++-Code. [Daten und Methodik von Google](https://blog.google/security/rust-in-android-move-fast-fix-things/).

Das stützt die Sprachwahl, ist aber kein gemessener Sicherheitsfaktor für
fastdup und kein Vergleich mit einer bestimmten Legacy-Appliance. fastdup
nutzt eng begrenzte `unsafe`-Schnittstellen und native Abhängigkeiten,
darunter Samba und Codec-Bibliotheken. Speichersicherheit allein belegt weder
Gesamtsicherheit noch Produktionsreife. Die
[gemessenen Unsafe-Grenzen](docs/benchmarks/hotpath-implementation3-2026-09-05.md#reproduktion-und-unsafe-nachweis)
dokumentieren den Ansatz.

## Auf Rocky Linux 10 installieren

Benötigt werden:

- Rocky Linux 10 auf x86-64
- Root-Rechte für die RPM-Installation
- zwei leere, physisch getrennte Blockgeräte: eines für Metadata und eines für DATA
- TCP 8080 aus dem Management-Netz erreichbar

Aktuelles Binärpaket herunterladen und installieren:

```bash
curl -LO https://github.com/ThatIsCraZy/fastdup/releases/download/v0.8.1/fastdup-0.8.1-1.el10.x86_64.rpm
curl -LO https://github.com/ThatIsCraZy/fastdup/releases/download/v0.8.1/SHA256SUMS
sha256sum --check --ignore-missing SHA256SUMS

sudo dnf install ./fastdup-0.8.1-1.el10.x86_64.rpm
sudo systemctl enable --now fastdup-agent.service fastdup-control.service
```

Danach im Browser öffnen:

```text
https://<appliance-host>:8080/
```

Das erste Zertifikat ist selbstsigniert. Mit `admin` / `fastdup01.` anmelden und
das Startpasswort sofort ersetzen. Die WebUI verlangt mindestens zwölf Zeichen,
bevor sie eine administrative Änderung annimmt.

Das Paket startet absichtlich nur die Management-Dienste. Es formatiert **keine**
Datenträger und mountet nicht automatisch ein Repository.

> [!CAUTION]
> Die Repository-Provisionierung löscht Partitionstabellen und sämtliche Daten
> auf beiden ausgewählten Geräten. Vor dem Fortfahren Modell, Seriennummer, WWN,
> Kapazität und HBA-Pfad in der WebUI prüfen.

## Einfache Verwaltung über die WebUI

Die WebUI ist im RPM enthalten und wird von der lokalen Control Plane
ausgeliefert. Über eine einzige Browseroberfläche kann ein Administrator:

- Metadata- und DATA-Geräte mit Schutz vor gefährlichen Auswahlen provisionieren
- das Repository mounten, sauber aushängen, recovern und offline scrubben
- SMB-Freigaben, Zugriffsregeln, Verschlüsselungsvorgaben und Quotas verwalten
- Durchsatz, Kapazität, Deduplizierung, CPU/RAM, Disk-I/O und Checkpoints überwachen
- Online-GC, Druckschwellen, Auto-Mount, Wartungsfenster, Small-File-Platzierung
  und optionale Advanced Reduction konfigurieren
- Jobs und Alarme prüfen, den Audit-Verlauf exportieren, TLS erneuern und
  Passwörter ändern

![fastdup-WebUI-Übersicht mit Beispieldaten](docs/assets/webui-overview.png)

<p align="center"><em>WebUI-Vorschau mit Beispieldaten: Repository-Zustand, Durchsatz, Datenreduktion, Kapazität und Disk-I/O.</em></p>

| Logische/physische Belegung und Laufwerksrollen | SMB-Freigaben und logische Quotas |
| --- | --- |
| ![Repository-Belegung in der fastdup-WebUI](docs/assets/webui-drives.png) | ![Verwaltung von SMB-Freigaben in der fastdup-WebUI](docs/assets/webui-shares.png) |

<p align="center"><em>WebUI-Vorschau mit synthetischen Beispieldaten.</em></p>

![Cache-Trefferraten der letzten fünf Minuten und Verified-Read-RAM-Kompression mit Beispieldaten](docs/assets/webui-cache.png)

## Ersteinrichtung

1. **RPM installieren** und `fastdup-agent` sowie `fastdup-control` wie oben starten.
2. **WebUI öffnen**, das erste Zertifikat akzeptieren oder lokal als
   vertrauenswürdig hinterlegen, anmelden und ein neues Admin-Passwort setzen.
3. Unter **„Laufwerke“** ein zulässiges Metadata-Gerät und ein zulässiges
   DATA-Gerät wählen. Die WebUI schließt Root-, Boot-, Swap-, gemountete,
   gehaltene und physisch überlappende Targets aus.
4. **Destruktive Bestätigung genau prüfen** und das Repository initialisieren.
   fastdup erzeugt und mountet die erforderlichen XFS-Pools mit festen Rollen.
5. Das **Repository mounten**.
6. Unter **„SMB-Freigaben“** einen Share anlegen; Benutzer/Gruppen, Read-only,
   Verschlüsselung, Access-Based Enumeration und optionale logische Quota wählen.
7. Den Betrieb über **„Übersicht“**, **„Telemetrie“** und **„Ereignisse“** überwachen.

TCP 8080 nur für das vorgesehene Management-Netz freigeben. Der SMB-Zugriff
folgt der Samba- und Firewall-Policy des Hosts.

## Tägliche Administration

| Aufgabe | Bereich der WebUI | Hinweise |
| --- | --- | --- |
| Zustand und Kapazität prüfen | **Übersicht** | Live-Durchsatz, Reduktion, Reserve und Disk-I/O |
| Mounten oder sauber aushängen | **Repository** | Unmount stoppt neue Mutationen und checkpointet zuerst |
| Integrität prüfen | **Repository → Offline-Scrub** | Erfordert ein offline geschaltetes Repository |
| Physische Targets verwalten | **Laufwerke** | Stabile Geräteidentitäten statt frei eingegebener Pfade |
| SMB-Shares anlegen/begrenzen | **SMB-Freigaben** | Benutzer/Gruppen, Read-only, Encryption, ABE und logische Quota |
| Historische Metriken ansehen | **Telemetrie** | Durchsatz, Ressourcen, Disk-I/O und Datenreduktion |
| Jobs und Alarme prüfen | **Ereignisse** | Fortschritt, Fehler, Alerts und CSV-Audit-Export |
| Runtime-Policy ändern | **Einstellungen** | GC, Druck, Platzierung, Wartung, TLS und Passwort |

systemd-Slices trennen den Repository-Prozess von der Management Plane. Ein
Neustart der WebUI oder ihres Agents stoppt das gemountete Repository nicht.
Der Repository-Runtime läuft ohne Swap und führt beim Shutdown über `SIGINT`
zuerst einen Checkpoint aus.

## Was fastdup speichert

Anwendungen sehen ein veränderbares POSIX-Dateisystem. Darunter speichert
fastdup unveränderliche, inhaltsidentifizierte Container und Manifeste:

```text
POSIX-/FUSE-/SMB-Write
          │
          ▼
 Live-Namensraum ──► SeqCDC-v1 ──► BLAKE3-256 ──► Exact Lookup
                                                        │
                              vorhandener geprüfter Chunk ◄─┤
                                                        │ neu
                                                        ▼
                                                  RAW oder Zstd
                                                        │
                                                        ▼
                                  Container ──► Manifest ──► Commit-WAL
```

Die dauerhaften Formate bleiben maßgeblich. Exact-/Similarity-Indizes,
Bloom-Filter und Read Caches sind nur Beschleunigung und können neu aufgebaut
werden. Recovery, Offline-Scrub und Writer prüfen dieselben versionierten
Invarianten.

Der aktuelle Dateisystemumfang enthält Random Writes, Sparse Files, Hardlinks,
Symlinks, xattrs/ACLs, Record Locks, reine Metadatenklone über
`copy_file_range`, Crash-Recovery, DATA-Tier-Recovery-Checkpoints, adaptive GC,
logische Quotas pro Share und policygesteuerte Small-File-Platzierung.

## Wartung über die Kommandozeile

Routinearbeiten gehören in die WebUI. Für Recovery oder skriptgesteuerte
Offline-Wartung Repository vorher beenden und aushängen:

```bash
fastdup-maintenance --offline scrub METADATA_ROOT DATA_ROOT
fastdup-maintenance --offline metadata-gc METADATA_ROOT DATA_ROOT
fastdup-maintenance --offline rebuild-exact METADATA_ROOT DATA_ROOT
fastdup-maintenance --offline rebuild-pool-indexes METADATA_ROOT DATA_ROOT
fastdup-maintenance --offline scrub-gc METADATA_ROOT DATA_ROOT
```

Der [Wartungsleitfaden](docs/operations/scrub-and-exact-index-rebuild.md)
beschreibt Recovery, Scrub, Index-Rebuild und GC im Detail.

Software entfernen und Repository-Daten absichtlich behalten:

```bash
sudo dnf remove fastdup
```

## Aktuelle Grenzen

- nur Linux x86-64; das veröffentlichte RPM zielt auf Rocky Linux 10
- benötigt ehrlichen Stable Storage und zwei physisch getrennte XFS-Tiers
- keine eingebaute Device Redundancy, Replikation, WORM, Encryption-at-Rest-
  Policy, Cloud Tier oder Schutz vor Geräteverlust
- POSIX-Umfang und breite Samba-/Client-Konformität noch unvollständig
- Veeam-Backup, nativer Fast Clone und begrenzte Hardened Immutability sind auf
  einer Labor-Appliance qualifiziert; die Linux-Repository-Integration bleibt
  experimentell, ist kein echtes XFS und enthält weder Veeam-Zertifizierung noch
  Support-Zusage
- Advanced Similarity Reduction bleibt bis zu breiterer Workload-Evidenz opt-in
- kein Produktions-Support, Performance-SLA oder Kapazitätsversprechen

Kommerzielle Backup-Appliances wie Dell PowerProtect Data Domain und HPE
StoreOnce bieten ausgereifte Integrationen, Retention, Cyber Resilience und
Support, die fastdup nicht besitzt. fastdup ist eine offene Implementierung für
Evaluation und Storage-Forschung, kein Drop-in-Ersatz.

## Für Entwickler

Das Projekt verwendet Rust 1.101.0 und Node.js 26. Mit rustup und npm lassen
sich im Projektverzeichnis dieselben Prüfungen wie in der CI ausführen.
Wiederhole die Installation bei Änderungen an Toolchain oder UI-Abhängigkeiten.

```bash
rustup toolchain install --no-self-update
npm --prefix web/fastdup-ui ci
./scripts/verify.sh
```

Das Skript prüft Rust und die UI parallel. In Rust laufen standardmäßig die
Bibliothekstests. `./scripts/verify.sh --full` ergänzt die Integrations-,
Programm- und Dokumentationstests. Beide Varianten prüfen Formatierung,
Architektur und Clippy und bauen die UI in einem temporären Verzeichnis.
`npm --prefix web/fastdup-ui run build` aktualisiert die eingebetteten UI-Dateien.

Cargo verwendet `.artifacts/target` und `.artifacts/tmp`. Vor dem ersten
direkten Cargo-Aufruf in einem frischen Checkout genügt
`mkdir -p .artifacts/tmp`. Lokale Entwicklungs- und Test-Builds kompilieren
inkrementell. `CARGO_INCREMENTAL=0` spart bei einmaligen Builds Speicherplatz.
`CARGO_PROFILE_TEST_DEBUG=line-tables-only` aktiviert Zeilenangaben in
Test-Backtraces.

Die folgenden Einzelbefehle prüfen mit Clippy zusätzlich Tests und Beispiele
und bauen das Release-Binary.

```bash
cargo test --locked --workspace --all-targets
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo build --locked --release -p fastdup-appliance
```

- [Verbindliche Domain-Sprache](CONTEXT.md)
- [Spezifikationen dauerhafter Formate](docs/specs/)
- [Testpläne](docs/testing/)
- [Messungen der Build- und Testzeiten](docs/testing/build-time-2026-12-30.md)
- [Betriebsanleitungen](docs/operations/)
- [Reproduzierbare Benchmarks](docs/benchmarks/)
- [Architektur der Control Plane](docs/operations/control-plane.md)
- [Status und Grenzen des Samba-VFS-Moduls](samba/vfs_fastdup/README.md)

## Lizenz

Der Rust-Workspace und die Projektdokumentation stehen unter der
[Apache License 2.0](LICENSE). Das In-Process-Samba-Modul unter
[`samba/vfs_fastdup`](samba/vfs_fastdup/README.md) steht separat unter
GPL-3.0-or-later, wie für ein Samba-VFS-Modul erforderlich.
