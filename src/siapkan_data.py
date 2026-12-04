import csv
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
import gzip
import hashlib
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory


REVISI = "e584cacb3c3f9246be8902a74ed257c5f3e40a19"
NAMA_ARSIP = "openfoodfacts-products.jsonl.gz"
URL_UNDUH = (
    "https://huggingface.co/datasets/openfoodfacts/openfoodfacts-jsonl-export/resolve/"
    f"{REVISI}/{NAMA_ARSIP}"
)
UKURAN_ARSIP = 7_683_519_547
SHA256_ARSIP = "f9d8a7eafec73d0b97be6fa44e988efce77b9510a462061f1f344691bec5e6e8"
TARGET_POTONGAN = 250_000_000
SKENARIO = {1: 4, 3: 12, 6: 24}


@dataclass(frozen=True)
class Potongan:
    urutan: int
    file: str
    ukuran_byte: int
    jumlah_baris: int
    sha256: str


def buat_potongan(arsip, folder):
    folder.mkdir()
    with gzip.open(arsip, "rb") as sumber:
        baris = sumber.readline()
        for urutan in range(1, max(SKENARIO.values()) + 1):
            nama = f"openfoodfacts_{urutan:03d}.jsonl"
            ukuran = 0
            jumlah = 0
            checksum = hashlib.sha256()

            with (folder / nama).open("wb", buffering=1024**2) as output:
                while baris and ukuran + len(baris) <= TARGET_POTONGAN:
                    if not baris.endswith(b"\n"):
                        raise ValueError(f"Baris JSONL tanpa pemisah akhir pada {nama}.")
                    output.write(baris)
                    ukuran += len(baris)
                    jumlah += 1
                    checksum.update(baris)
                    baris = sumber.readline()

            if not jumlah or not baris:
                raise ValueError(f"Arsip tidak cukup untuk membentuk potongan lengkap {nama}.")

            print(f"{nama}: {ukuran:,} byte, {jumlah:,} baris", flush=True)
            # Baris yang melampaui target menjadi baris pertama potongan berikutnya.
            yield Potongan(urutan, f"data/raw/{nama}", ukuran, jumlah, checksum.hexdigest())


def periksa_potongan(folder, potongan):
    contoh = None
    jumlah_sampel = 0
    for data in potongan:
        path = folder / Path(data.file).name
        checksum = hashlib.sha256()
        posisi_sampel = {1, (data.jumlah_baris + 1) // 2, data.jumlah_baris}
        jumlah = 0
        with path.open("rb") as stream:
            for jumlah, baris in enumerate(stream, start=1):
                checksum.update(baris)
                if jumlah in posisi_sampel:
                    rekaman = json.loads(baris)
                    if not baris.endswith(b"\n") or not isinstance(rekaman, dict):
                        raise ValueError(f"Sampel JSONL tidak utuh di {path.name} baris {jumlah}.")
                    jumlah_sampel += 1
                    if contoh is None:
                        kategori = rekaman.get("categories_tags")
                        nutriments = rekaman.get("nutriments")
                        if (
                            isinstance(kategori, list)
                            and kategori
                            and isinstance(nutriments, dict)
                            and "sugars_100g" in nutriments
                        ):
                            contoh = {
                                "file": data.file,
                                "baris": jumlah,
                                "categories_tags": kategori,
                                "nutriments": {"sugars_100g": nutriments["sugars_100g"]},
                            }

        if (
            path.stat().st_size != data.ukuran_byte
            or jumlah != data.jumlah_baris
            or checksum.hexdigest() != data.sha256
        ):
            raise ValueError(f"Hasil baca ulang tidak cocok dengan {path.name}.")

    return jumlah_sampel, contoh


def tulis_csv(path, baris):
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=baris[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(baris)


def tulis_manifest(folder, potongan, sumber):
    folder.mkdir()
    ringkasan = []
    for target_gb, jumlah_file in SKENARIO.items():
        pilihan = potongan[:jumlah_file]
        daftar_file = f"input_{target_gb}gb.csv"
        tulis_csv(folder / daftar_file, [asdict(data) for data in pilihan])
        ringkasan.append({
            "target_gb": target_gb,
            "daftar_input": daftar_file,
            "jumlah_file": len(pilihan),
            "ukuran_aktual_byte": sum(data.ukuran_byte for data in pilihan),
            "jumlah_baris": sum(data.jumlah_baris for data in pilihan),
        })
    if ringkasan[-1]["ukuran_aktual_byte"] <= 5_000_000_000:
        raise ValueError("Skenario terbesar harus melebihi 5.000.000.000 byte.")

    tulis_csv(folder / "skenario.csv", ringkasan)
    (folder / "sumber.json").write_text(
        json.dumps(sumber, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    return ringkasan


def main():
    proyek = Path(__file__).resolve().parents[1]
    data = proyek / "data"
    arsip = data / "sumber" / NAMA_ARSIP
    raw = data / "raw"
    manifest = data / "manifest"

    if raw.exists():
        raise FileExistsError(f"Folder potongan sudah ada: {raw}")
    stat_arsip = arsip.stat()
    if stat_arsip.st_size != UKURAN_ARSIP:
        raise ValueError("Ukuran arsip tidak cocok dengan revisi Open Food Facts di panduan.")
    with arsip.open("rb") as stream:
        checksum = hashlib.file_digest(stream, "sha256").hexdigest()
    if checksum != SHA256_ARSIP:
        raise ValueError("SHA-256 arsip tidak cocok dengan checksum resmi Open Food Facts.")
    print("SHA-256 arsip cocok dengan revisi Open Food Facts yang ditetapkan.", flush=True)

    if shutil.disk_usage(data).free < TARGET_POTONGAN * max(SKENARIO.values()):
        raise OSError("Ruang kosong tidak cukup untuk 24 potongan JSONL.")

    with TemporaryDirectory(prefix="tahap_03_", dir=arsip.parent) as sementara:
        raw_baru = Path(sementara) / "raw"
        manifest_baru = Path(sementara) / "manifest"
        potongan = list(buat_potongan(arsip, raw_baru))
        jumlah_sampel, contoh = periksa_potongan(raw_baru, potongan)
        stat_akhir = arsip.stat()
        if (stat_arsip.st_size, stat_arsip.st_mtime_ns) != (stat_akhir.st_size, stat_akhir.st_mtime_ns):
            raise RuntimeError("Arsip berubah selama penyiapan data.")

        wib = timezone(timedelta(hours=7))
        waktu_arsip = datetime.fromtimestamp(stat_arsip.st_mtime, tz=wib)
        metadata = {
            "arsip": arsip.relative_to(proyek).as_posix(),
            "url_unduh": URL_UNDUH,
            "revisi": REVISI,
            "tanggal_unduh_perkiraan_wib": waktu_arsip.date().isoformat(),
            "dasar_tanggal_unduh": "waktu modifikasi file arsip lokal dalam WIB",
            "ukuran_byte": stat_arsip.st_size,
            "sha256_resmi": SHA256_ARSIP,
            "sha256_lokal": checksum,
            "checksum_cocok": True,
            "target_byte_per_potongan": TARGET_POTONGAN,
            "sampel_json_valid": jumlah_sampel,
            "posisi_sampel": "baris pertama, tengah, dan terakhir pada setiap potongan",
            "contoh_struktur": contoh,
        }
        ringkasan = tulis_manifest(manifest_baru, potongan, metadata)

        if manifest.exists():
            for path in manifest_baru.glob("*.csv"):
                acuan = manifest / path.name
                if path.read_text(encoding="utf-8") != acuan.read_text(encoding="utf-8"):
                    raise ValueError(f"Hasil ekstraksi berbeda dari manifest yang tersimpan: {path.name}.")
        else:
            manifest_baru.rename(manifest)
        raw_baru.rename(raw)

    print(f"Teruji {jumlah_sampel} sampel JSON utuh.")
    for hasil in ringkasan:
        print(f"{hasil['target_gb']} GB: {hasil['jumlah_file']} potongan, {hasil['ukuran_aktual_byte']:,} byte.")


if __name__ == "__main__":
    main()
