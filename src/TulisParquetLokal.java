import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

public final class TulisParquetLokal {
    private static final MessageType SKEMA = MessageTypeParser.parseMessageType("""
        message produk {
            optional binary kode_produk (UTF8);
            required binary kategori (UTF8);
            required double gula_100g;
        }
        """);

    private record BerkasLokal(Path path) implements OutputFile {
        private PositionOutputStream buka(OpenOption... opsi) throws IOException {
            OutputStream stream = new BufferedOutputStream(Files.newOutputStream(path, opsi));
            return new PositionOutputStream() {
                private long posisi;

                @Override
                public long getPos() {
                    return posisi;
                }

                @Override
                public void write(int nilai) throws IOException {
                    stream.write(nilai);
                    posisi++;
                }

                @Override
                public void write(byte[] data, int awal, int jumlah) throws IOException {
                    stream.write(data, awal, jumlah);
                    posisi += jumlah;
                }

                @Override
                public void flush() throws IOException {
                    stream.flush();
                }

                @Override
                public void close() throws IOException {
                    stream.close();
                }
            };
        }

        @Override
        public PositionOutputStream create(long ukuranBlok) throws IOException {
            return buka(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
        }

        @Override
        public PositionOutputStream createOrOverwrite(long ukuranBlok) throws IOException {
            return buka(StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
        }

        @Override
        public boolean supportsBlockSize() {
            return false;
        }

        @Override
        public long defaultBlockSize() {
            return 0L;
        }
    }

    public static void main(String[] args) throws IOException {
        Path sumber = Path.of(args[0]);
        Path tujuan = Path.of(args[1]);
        ObjectMapper json = new ObjectMapper();
        SimpleGroupFactory factory = new SimpleGroupFactory(SKEMA);

        try (var daftar = Files.list(sumber)) {
            for (Path bagian : daftar.filter(p -> p.getFileName().toString().endsWith(".jsonl")).sorted().toList()) {
                String nama = bagian.getFileName().toString().replace(".jsonl", ".parquet");
                try (var input = Files.newBufferedReader(bagian);
                     var output = ExampleParquetWriter.builder(new BerkasLokal(tujuan.resolve(nama)))
                             .withType(SKEMA)
                             .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                             .build()) {
                    for (String baris; (baris = input.readLine()) != null; ) {
                        JsonNode nilai = json.readTree(baris);
                        Group produk = factory.newGroup();
                        if (!nilai.get(0).isNull()) {
                            produk.append("kode_produk", nilai.get(0).textValue());
                        }
                        produk.append("kategori", nilai.get(1).textValue());
                        produk.append("gula_100g", nilai.get(2).doubleValue());
                        output.write(produk);
                    }
                }
            }
        }
    }
}
