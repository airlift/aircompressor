/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.airlift.compress.v3.zstd;

import com.google.common.io.Resources;
import com.google.common.primitives.Bytes;
import io.airlift.compress.v3.AbstractTestCompression;
import io.airlift.compress.v3.Compressor;
import io.airlift.compress.v3.TestingData;
import io.airlift.compress.v3.benchmark.DataSet;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.function.DoubleSupplier;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public abstract class AbstractTestZstd
        extends AbstractTestCompression
{
    @Override
    protected abstract ZstdCompressor getCompressor();

    @Override
    protected abstract ZstdDecompressor getDecompressor();

    protected boolean isSkippableFrameSupported()
    {
        return true;
    }

    // Ideally, this should be covered by super.testDecompressWithOutputPadding(...), but the data written by the native
    // compressor doesn't include checksums, so it's not a comprehensive test. The dataset for this test has a checksum.
    @Test
    void testDecompressWithOutputPaddingAndChecksum()
            throws IOException
    {
        int padding = 1021;

        byte[] compressed = Resources.toByteArray(Resources.getResource("data/zstd/with-checksum.zst"));
        byte[] uncompressed = Resources.toByteArray(Resources.getResource("data/zstd/with-checksum"));

        byte[] output = new byte[uncompressed.length + padding * 2]; // pre + post padding
        int decompressedSize = getDecompressor().decompress(compressed, 0, compressed.length, output, padding, output.length - padding);

        assertByteArraysEqual(uncompressed, 0, uncompressed.length, output, padding, decompressedSize);
    }

    @Test
    void testConcatenatedFrames()
            throws IOException
    {
        byte[] compressed = Resources.toByteArray(Resources.getResource("data/zstd/multiple-frames.zst"));
        byte[] uncompressed = Resources.toByteArray(Resources.getResource("data/zstd/multiple-frames"));

        byte[] output = new byte[uncompressed.length];
        getDecompressor().decompress(compressed, 0, compressed.length, output, 0, output.length);

        assertByteArraysEqual(uncompressed, 0, uncompressed.length, output, 0, output.length);
    }

    @Test
    void testConcatenatedFramesWithDifferentHuffmanTables()
    {
        // Each frame has two blocks, and the second one can reuse the Huffman table of the first (treeless literals)
        Random random = new Random(42);
        byte[] first = new byte[136 * 1024];
        byte[] second = new byte[first.length];
        for (int i = 0; i < first.length; i++) {
            first[i] = (byte) random.nextInt(16);
            second[i] = (byte) (128 + random.nextInt(50));
        }
        byte[] compressed = Bytes.concat(compress(first), compress(second));

        byte[] expected = Bytes.concat(first, second);
        byte[] decompressed = new byte[expected.length];
        int decompressedSize = getDecompressor().decompress(compressed, 0, compressed.length, decompressed, 0, decompressed.length);

        assertByteArraysEqual(expected, 0, expected.length, decompressed, 0, decompressedSize);
    }

    @Test
    void testDecompressEmptyContent()
    {
        for (String frame : List.of(
                // dictionary ID 0 is equivalent to an omitted dictionary ID
                "28b52ffd230000000000010000",
                // compressed block with empty raw literals and no sequences
                "28b52ffd00001500000000")) {
            byte[] compressed = HexFormat.of().parseHex(frame);
            for (int length : new int[] {0, 16}) {
                byte[] output = new byte[length];
                assertThat(getDecompressor().decompress(compressed, 0, compressed.length, output, 0, output.length))
                        .as("%s with %s output bytes", frame, length)
                        .isZero();
            }
        }
    }

    @Test
    void testDecompressSkippableFrames()
    {
        if (!isSkippableFrameSupported()) {
            Assumptions.abort("Skippable frames not supported");
        }

        // skippable frame with no payload
        byte[] emptySkippableFrame = HexFormat.of().parseHex("502a4d1800000000");
        for (int length : new int[] {0, 16}) {
            byte[] output = new byte[length];
            assertThat(getDecompressor().decompress(emptySkippableFrame, 0, emptySkippableFrame.length, output, 0, output.length))
                    .as("%s output bytes", length)
                    .isZero();
        }

        byte[] first = "first frame".getBytes(UTF_8);
        byte[] second = "second frame".getBytes(UTF_8);
        // skippable frame with the last magic number, 0x184D2A5F, and a 4 byte payload
        byte[] skippableFrame = HexFormat.of().parseHex("5f2a4d180400000001020304");
        byte[] compressed = Bytes.concat(compress(first), skippableFrame, compress(second));

        byte[] expected = Bytes.concat(first, second);
        byte[] decompressed = new byte[expected.length];
        int decompressedSize = getDecompressor().decompress(compressed, 0, compressed.length, decompressed, 0, decompressed.length);

        assertByteArraysEqual(expected, 0, expected.length, decompressed, 0, decompressedSize);
    }

    @Test
    void testInvalidSequenceOffset()
            throws IOException
    {
        byte[] compressed = Resources.toByteArray(Resources.getResource("data/zstd/offset-before-start.zst"));
        byte[] output = new byte[compressed.length * 10];

        assertThatThrownBy(() -> getDecompressor().decompress(compressed, 0, compressed.length, output, 0, output.length))
                .hasMessageMatching("Input is corrupted.*|Data corruption detected.*");
    }

    @Test
    void testSmallLiteralsAfterIncompressibleLiterals()
            throws IOException
    {
        // Ensure the compressor doesn't try to reuse a huffman table that was created speculatively for a previous block
        // which ended up emitting raw literals due to insufficient gain
        Compressor compressor = getCompressor();

        byte[] original = Resources.toByteArray(Resources.getResource("data/zstd/small-literals-after-incompressible-literals"));
        int maxCompressLength = compressor.maxCompressedLength(original.length);

        byte[] compressed = new byte[maxCompressLength];
        int compressedSize = compressor.compress(original, 0, original.length, compressed, 0, compressed.length);

        byte[] decompressed = new byte[original.length];
        int decompressedSize = getDecompressor().decompress(compressed, 0, compressedSize, decompressed, 0, decompressed.length);

        assertByteArraysEqual(original, 0, original.length, decompressed, 0, decompressedSize);
    }

    @Test
    void testHuffmanTableOfBlockStoredRaw()
    {
        // Block 1 builds a Huffman table for its literals but misses the minimum gain, so it is stored raw.
        // Block 2 commits with raw literals, and block 3 reuses the previous table (treeless literals).
        // The table built for block 1 must not become the previous table: the decoder never received it.
        byte[] original = generateHuffmanTableOfBlockStoredRaw();

        Compressor compressor = getCompressor();
        byte[] compressed = new byte[compressor.maxCompressedLength(original.length)];
        int compressedSize = compressor.compress(original, 0, original.length, compressed, 0, compressed.length);

        byte[] decompressed = new byte[original.length];
        int decompressedSize = getDecompressor().decompress(compressed, 0, compressedSize, decompressed, 0, decompressed.length);
        assertByteArraysEqual(original, 0, original.length, decompressed, 0, decompressedSize);

        decompressed = new byte[original.length];
        decompressedSize = getVerifyDecompressor().decompress(compressed, 0, compressedSize, decompressed, 0, decompressed.length);
        assertByteArraysEqual(original, 0, original.length, decompressed, 0, decompressedSize);
    }

    private static byte[] generateHuffmanTableOfBlockStoredRaw()
    {
        // mulberry32, seed 7
        int[] state = {7};
        DoubleSupplier random = () -> {
            state[0] += 0x6d2b79f5;
            int s = state[0];
            int t = (s ^ (s >>> 15)) * (1 | s);
            t = (t + ((t ^ (t >>> 7)) * (61 | t))) ^ t;
            return ((t ^ (t >>> 14)) & 0xFFFF_FFFFL) / 4294967296.0;
        };

        int blockSize = 128 * 1024;
        byte[] data = new byte[3 * blockSize];
        for (int i = 0; i < blockSize; i++) {
            data[i] = (byte) (random.getAsDouble() < 0.15961 ? Math.floor(random.getAsDouble() * 16) : Math.floor(random.getAsDouble() * 256));
        }
        for (int i = 0; i < 600; i++) {
            data[2 * blockSize + i] = (byte) Math.floor(Math.pow(random.getAsDouble(), 3) * 256);
        }
        return data;
    }

    @Test
    void testLargeRle()
            throws IOException
    {
        // Dataset that produces an RLE block with 3-byte header

        Compressor compressor = getCompressor();

        byte[] original = Resources.toByteArray(Resources.getResource("data/zstd/large-rle"));
        int maxCompressLength = compressor.maxCompressedLength(original.length);

        byte[] compressed = new byte[maxCompressLength];
        int compressedSize = compressor.compress(original, 0, original.length, compressed, 0, compressed.length);

        byte[] decompressed = new byte[original.length];
        int decompressedSize = getDecompressor().decompress(compressed, 0, compressedSize, decompressed, 0, decompressed.length);

        assertByteArraysEqual(original, 0, original.length, decompressed, 0, decompressedSize);
    }

    @Test
    void testIncompressibleData()
            throws IOException
    {
        // Incompressible data that would require more than maxCompressedLength(...) to store

        Compressor compressor = getCompressor();

        byte[] original = Resources.toByteArray(Resources.getResource("data/zstd/incompressible"));
        int maxCompressLength = compressor.maxCompressedLength(original.length);

        byte[] compressed = new byte[maxCompressLength];
        int compressedSize = compressor.compress(original, 0, original.length, compressed, 0, compressed.length);

        byte[] decompressed = new byte[original.length];
        int decompressedSize = getDecompressor().decompress(compressed, 0, compressedSize, decompressed, 0, decompressed.length);

        assertByteArraysEqual(original, 0, original.length, decompressed, 0, decompressedSize);
    }

    @Test
    void testStreamCompressionRatioAfterWindowSlide()
            throws IOException
    {
        // Data with repetitions that always fit within the window. ZstdJavaOutputStream slides its window
        // several times while compressing it, and matches must still be found after each slide.
        Random random = new Random(42);
        byte[] vocabulary = new byte[256 * 1024];
        random.nextBytes(vocabulary);

        ByteArrayOutputStream originalStream = new ByteArrayOutputStream();
        while (originalStream.size() < 16 * 1024 * 1024) {
            originalStream.write(vocabulary, random.nextInt(vocabulary.length - 4096), 64 + random.nextInt(4000));
            originalStream.write(random.nextInt());
        }
        byte[] original = originalStream.toByteArray();

        ByteArrayOutputStream compressedStream = new ByteArrayOutputStream();
        try (ZstdJavaOutputStream output = new ZstdJavaOutputStream(compressedStream)) {
            for (int i = 0; i < original.length; i += 8192) {
                output.write(original, i, Math.min(8192, original.length - i));
            }
        }
        byte[] compressed = compressedStream.toByteArray();

        byte[] decompressed = new byte[original.length];
        int decompressedSize = getDecompressor().decompress(compressed, 0, compressed.length, decompressed, 0, decompressed.length);
        assertByteArraysEqual(original, 0, original.length, decompressed, 0, decompressedSize);

        // Without matches across window slides the ratio degrades to over 50%
        assertThat(compressed.length).isLessThan(original.length / 5);
    }

    @Test
    void testMaxCompressedSize()
    {
        assertThat(getCompressor().maxCompressedLength(0)).isEqualTo(64);
        assertThat(getCompressor().maxCompressedLength(64 * 1024)).isEqualTo(65_824);
        assertThat(getCompressor().maxCompressedLength(128 * 1024)).isEqualTo(131_584);
        assertThat(getCompressor().maxCompressedLength(128 * 1024 + 1)).isEqualTo(131_585);
    }

    // test over data sets, should the result depend on input size or its compressibility
    @Test
    void testGetDecompressedSize()
    {
        for (DataSet dataSet : TestingData.DATA_SETS) {
            testGetDecompressedSize(dataSet);
        }
    }

    private void testGetDecompressedSize(DataSet dataSet)
    {
        Compressor compressor = getCompressor();
        byte[] originalUncompressed = dataSet.getUncompressed();
        byte[] compressed = new byte[compressor.maxCompressedLength(originalUncompressed.length)];

        int compressedLength = compressor.compress(originalUncompressed, 0, originalUncompressed.length, compressed, 0, compressed.length);

        assertThat(getDecompressor().getDecompressedSize(compressed, 0, compressedLength)).isEqualTo(originalUncompressed.length);

        int padding = 10;
        byte[] compressedWithPadding = new byte[compressedLength + padding];
        Arrays.fill(compressedWithPadding, (byte) 42);
        System.arraycopy(compressed, 0, compressedWithPadding, padding, compressedLength);
        assertThat(getDecompressor().getDecompressedSize(compressedWithPadding, padding, compressedLength)).isEqualTo(originalUncompressed.length);
    }

    @Test
    void testVerifyMagicInAllFrames()
            throws IOException
    {
        byte[] compressed = Resources.toByteArray(Resources.getResource("data/zstd/bad-second-frame.zst"));
        byte[] uncompressed = Resources.toByteArray(Resources.getResource("data/zstd/multiple-frames"));
        byte[] output = new byte[uncompressed.length];
        assertThatThrownBy(() -> getDecompressor().decompress(compressed, 0, compressed.length, output, 0, output.length))
                .hasMessageMatching("Invalid magic prefix.*|Src size is incorrect.*");
    }

    @Test
    void testDecompressIsMissingData()
    {
        byte[] input = new byte[] {40, -75, 47, -3, 32, 0, 1, 0};
        byte[] output = new byte[1024];
        assertThatThrownBy(() -> getDecompressor().decompress(input, 0, input.length, output, 0, output.length))
                .hasMessageMatching(".*Not enough input bytes.*|Src size is incorrect.*");
    }

    @Test
    void testBadHuffmanData()
            throws IOException
    {
        ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        // Magic
        buffer.write(new byte[] {
                (byte) 0b0010_1000,
                (byte) 0b1011_0101,
                (byte) 0b0010_1111,
                (byte) 0b1111_1101,
        });
        // Frame header
        buffer.write(0);
        buffer.write(0);
        // Block header COMPRESSED_BLOCK
        buffer.write(new byte[] {
                (byte) 0b1111_0100,
                (byte) 0b0000_0000,
                (byte) 0b0000_0000,
        });
        // Literals header
        buffer.write(new byte[] {
                // literalsBlockType COMPRESSED_LITERALS_BLOCK
                // + literals type
                0b0000_1010,
                // ... header remainder
                0b0000_0000,
                // compressedSize
                0b0011_1100,
                0b0000_0000,
        });
        // Huffman inputSize
        buffer.write(128);
        // weight value
        buffer.write(0b0001_0000);
        // Bad start values
        buffer.write(new byte[] {(byte) 255, (byte) 255});
        buffer.write(new byte[] {(byte) 255, (byte) 255});
        buffer.write(new byte[] {(byte) 255, (byte) 255});

        buffer.write(new byte[10]);

        byte[] data = buffer.toByteArray();

        assertThatThrownBy(() -> getDecompressor().decompress(data, 0, data.length, new byte[10], 0, 10))
                .hasMessageMatching(".*Not enough input bytes.*|Src size is incorrect.*");
    }

    private byte[] compress(byte[] uncompressed)
    {
        Compressor compressor = getCompressor();
        byte[] compressed = new byte[compressor.maxCompressedLength(uncompressed.length)];
        int compressedLength = compressor.compress(uncompressed, 0, uncompressed.length, compressed, 0, compressed.length);
        return Arrays.copyOf(compressed, compressedLength);
    }
}
