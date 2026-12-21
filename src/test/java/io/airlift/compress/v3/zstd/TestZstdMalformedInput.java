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
import io.airlift.compress.v3.MalformedInputException;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;

import static io.airlift.compress.v3.zstd.Constants.COMPRESSED_LITERALS_BLOCK;
import static io.airlift.compress.v3.zstd.Constants.SIZE_OF_BLOCK_HEADER;
import static io.airlift.compress.v3.zstd.Constants.SIZE_OF_INT;
import static io.airlift.compress.v3.zstd.Constants.TREELESS_LITERALS_BLOCK;
import static io.airlift.compress.v3.zstd.ZstdFrameDecompressor.readFrameHeader;
import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static sun.misc.Unsafe.ARRAY_BYTE_BASE_OFFSET;

// The Java and native decompressors must report invalid input the same way, so callers can rely on MalformedInputException
class TestZstdMalformedInput
{
    private static final byte[] UNCOMPRESSED = new byte[1000];
    // corrupt zstd v0.6 frame found by fuzzing, which libzstd reports as a generic error
    private static final byte[] LEGACY_FRAME = HexFormat.of().parseHex("26b52ffd56fdb5022f28fd20c9000100fc00fd0000");

    @Test
    void testDecompressTruncatedInput()
    {
        // skippable frame with the last magic number, 0x184D2A5F, and a 4 byte payload
        byte[] skippableFrame = HexFormat.of().parseHex("5f2a4d180400000001020304");
        byte[] output = new byte[UNCOMPRESSED.length];
        for (byte[] compressed : List.of(compress(UNCOMPRESSED), skippableFrame)) {
            for (ZstdDecompressor decompressor : decompressors()) {
                for (int length = 1; length < compressed.length; length++) {
                    int truncatedLength = length;
                    assertThatThrownBy(() -> decompressor.decompress(compressed, 0, truncatedLength, output, 0, output.length))
                            .as("%s with %s of %s input bytes", decompressor.getClass().getSimpleName(), truncatedLength, compressed.length)
                            .isInstanceOf(MalformedInputException.class);
                }
            }
        }
    }

    @Test
    void testDecompressCorruptInput()
            throws IOException
    {
        byte[] compressed = Resources.toByteArray(Resources.getResource("data/zstd/offset-before-start.zst"));
        byte[] output = new byte[compressed.length * 10];
        for (ZstdDecompressor decompressor : decompressors()) {
            assertThatThrownBy(() -> decompressor.decompress(compressed, 0, compressed.length, output, 0, output.length))
                    .as(decompressor.getClass().getSimpleName())
                    .isInstanceOf(MalformedInputException.class)
                    .hasMessageMatching("Input is corrupted.*|Data corruption detected.*");
        }
    }

    @Test
    void testDecompressBadChecksum()
            throws IOException
    {
        byte[] compressed = Resources.toByteArray(Resources.getResource("data/zstd/with-checksum.zst"));
        byte[] uncompressed = Resources.toByteArray(Resources.getResource("data/zstd/with-checksum"));
        compressed[compressed.length - 1] ^= 1;
        byte[] output = new byte[uncompressed.length];
        for (ZstdDecompressor decompressor : decompressors()) {
            assertThatThrownBy(() -> decompressor.decompress(compressed, 0, compressed.length, output, 0, output.length))
                    .as(decompressor.getClass().getSimpleName())
                    .isInstanceOf(MalformedInputException.class)
                    .hasMessageMatching("Bad checksum.*|Restored data doesn't match checksum.*");
        }
    }

    @Test
    void testDecompressOutputTooSmall()
    {
        byte[] compressed = compress(UNCOMPRESSED);
        for (ZstdDecompressor decompressor : decompressors()) {
            for (int length : new int[] {0, UNCOMPRESSED.length - 1}) {
                byte[] output = new byte[length];
                assertThatThrownBy(() -> decompressor.decompress(compressed, 0, compressed.length, output, 0, output.length))
                        .as("%s with %s output bytes", decompressor.getClass().getSimpleName(), length)
                        .isInstanceOf(MalformedInputException.class)
                        .hasMessageMatching("Output buffer too small.*|Destination buffer is too small.*");
            }
        }
    }

    @Test
    void testDecompressInvalidMagicAfterEmptyFrame()
    {
        // the first frame declares a content size of zero, so a caller that sizes the output from its header passes an empty buffer
        byte[] corruptFrame = compress(UNCOMPRESSED);
        corruptFrame[0] ^= 1;
        byte[] compressed = Bytes.concat(compress(new byte[0]), corruptFrame);
        byte[] output = new byte[0];
        for (ZstdDecompressor decompressor : decompressors()) {
            assertThatThrownBy(() -> decompressor.decompress(compressed, 0, compressed.length, output, 0, output.length))
                    .as(decompressor.getClass().getSimpleName())
                    .isInstanceOf(MalformedInputException.class)
                    .hasMessageMatching("Invalid magic prefix.*|Src size is incorrect.*");
        }
    }

    @Test
    void testDecompressLegacyFrame()
    {
        byte[] output = new byte[UNCOMPRESSED.length];
        for (byte[] compressed : List.of(LEGACY_FRAME, Bytes.concat(compress(UNCOMPRESSED), LEGACY_FRAME))) {
            for (ZstdDecompressor decompressor : decompressors()) {
                assertThatThrownBy(() -> decompressor.decompress(compressed, 0, compressed.length, output, 0, output.length))
                        .as("%s with %s input bytes", decompressor.getClass().getSimpleName(), compressed.length)
                        .isInstanceOf(MalformedInputException.class)
                        .hasMessageMatching("Invalid magic prefix: fd2fb526.*");
            }
        }
    }

    @Test
    void testDecompressTreelessLiteralsWithoutHuffmanTable()
    {
        byte[] uncompressed = generateHuffmanCompressible();
        byte[] compressed = compress(uncompressed);
        byte[] corruptFrame = removeHuffmanTable(compressed);
        byte[] output = new byte[uncompressed.length];
        for (ZstdDecompressor decompressor : decompressors()) {
            assertThatThrownBy(() -> decompressor.decompress(corruptFrame, 0, corruptFrame.length, output, 0, output.length))
                    .as("%s before any other frame", decompressor.getClass().getSimpleName())
                    .isInstanceOf(MalformedInputException.class)
                    .hasMessageMatching("Dictionary is corrupted.*");

            // the table of a frame from an earlier call must not be used
            assertThat(decompressor.decompress(compressed, 0, compressed.length, output, 0, output.length)).isEqualTo(uncompressed.length);
            assertThatThrownBy(() -> decompressor.decompress(corruptFrame, 0, corruptFrame.length, output, 0, output.length))
                    .as("%s after a valid frame", decompressor.getClass().getSimpleName())
                    .isInstanceOf(MalformedInputException.class)
                    .hasMessageMatching("Dictionary is corrupted.*");
        }
    }

    @Test
    void testDecompressTreelessLiteralsWithoutHuffmanTableInSecondFrame()
    {
        byte[] uncompressed = generateHuffmanCompressible();
        byte[] frame = compress(uncompressed);
        byte[] compressed = Bytes.concat(frame, removeHuffmanTable(frame));
        byte[] output = new byte[uncompressed.length * 2];
        for (ZstdDecompressor decompressor : decompressors()) {
            assertThatThrownBy(() -> decompressor.decompress(compressed, 0, compressed.length, output, 0, output.length))
                    .as(decompressor.getClass().getSimpleName())
                    .isInstanceOf(MalformedInputException.class)
                    .hasMessageMatching("Dictionary is corrupted.*");
        }
    }

    @Test
    void testStreamTreelessLiteralsWithoutHuffmanTableInSecondFrame()
            throws IOException
    {
        byte[] uncompressed = generateHuffmanCompressible();
        byte[] frame = compress(uncompressed);
        byte[] compressed = Bytes.concat(frame, removeHuffmanTable(frame));
        for (ZstdInputStreamBase delegate : List.of(
                new ZstdJavaInputStream(new ByteArrayInputStream(compressed)),
                new ZstdNativeInputStream(new ByteArrayInputStream(compressed)))) {
            try (ZstdInputStream in = new ZstdInputStream(delegate)) {
                assertThatThrownBy(in::readAllBytes)
                        .as(delegate.getClass().getSimpleName())
                        .isInstanceOf(MalformedInputException.class)
                        .hasMessageMatching("Dictionary is corrupted.*");
            }
        }
    }

    @Test
    void testGetDecompressedSizeTruncatedHeader()
    {
        byte[] compressed = compress(UNCOMPRESSED);
        for (ZstdDecompressor decompressor : decompressors()) {
            for (int length = 0; length <= 5; length++) {
                int truncatedLength = length;
                assertThatThrownBy(() -> decompressor.getDecompressedSize(compressed, 0, truncatedLength))
                        .as("%s with %s input bytes", decompressor.getClass().getSimpleName(), truncatedLength)
                        .isInstanceOf(MalformedInputException.class)
                        .hasMessageMatching("Not enough input bytes.*|Invalid or truncated frame header.*");
            }
        }
    }

    @Test
    void testGetDecompressedSizeInvalidMagic()
    {
        byte[] compressed = compress(UNCOMPRESSED);
        compressed[0] ^= 1;
        for (ZstdDecompressor decompressor : decompressors()) {
            assertThatThrownBy(() -> decompressor.getDecompressedSize(compressed, 0, compressed.length))
                    .as(decompressor.getClass().getSimpleName())
                    .isInstanceOf(MalformedInputException.class)
                    .hasMessageMatching("Invalid magic prefix.*|Invalid or truncated frame header.*");
        }
    }

    @Test
    void testGetDecompressedSizeLegacyFrame()
    {
        for (ZstdDecompressor decompressor : decompressors()) {
            assertThatThrownBy(() -> decompressor.getDecompressedSize(LEGACY_FRAME, 0, LEGACY_FRAME.length))
                    .as(decompressor.getClass().getSimpleName())
                    .isInstanceOf(MalformedInputException.class)
                    .hasMessageMatching("Invalid magic prefix: fd2fb526.*");
        }
    }

    private static List<ZstdDecompressor> decompressors()
    {
        return List.of(new ZstdJavaDecompressor(), new ZstdNativeDecompressor());
    }

    private static byte[] compress(byte[] uncompressed)
    {
        ZstdCompressor compressor = new ZstdJavaCompressor();
        byte[] compressed = new byte[compressor.maxCompressedLength(uncompressed.length)];
        int compressedLength = compressor.compress(uncompressed, 0, uncompressed.length, compressed, 0, compressed.length);
        return Arrays.copyOf(compressed, compressedLength);
    }

    private static byte[] generateHuffmanCompressible()
    {
        Random random = new Random(42);
        byte[] data = new byte[8 * 1024];
        for (int i = 0; i < data.length; i++) {
            data[i] = (byte) random.nextInt(16);
        }
        return data;
    }

    // Changes the literals of the first block to treeless, which reuse the Huffman table of an earlier block, and removes their table.
    // The content and its checksum stay the same, so the frame is only invalid because there is no earlier block.
    private static byte[] removeHuffmanTable(byte[] frame)
    {
        int blockOffset = SIZE_OF_INT + (int) readFrameHeader(frame, ARRAY_BYTE_BASE_OFFSET + SIZE_OF_INT, ARRAY_BYTE_BASE_OFFSET + frame.length).headerSize;
        int literalsOffset = blockOffset + SIZE_OF_BLOCK_HEADER;
        int tableOffset = literalsOffset + SIZE_OF_INT;

        ByteBuffer buffer = ByteBuffer.wrap(frame.clone()).order(LITTLE_ENDIAN);
        // literals header: 2 bits block type, 2 bits size format, 14 bits uncompressed size, 14 bits compressed size
        int literalsHeader = buffer.getInt(literalsOffset);
        assertThat(literalsHeader & 0b1111).isEqualTo(0b1000 | COMPRESSED_LITERALS_BLOCK);
        int tableSize = new Huffman().readTable(frame, ARRAY_BYTE_BASE_OFFSET + tableOffset, literalsHeader >>> 18);

        buffer.putInt(literalsOffset, (literalsHeader | TREELESS_LITERALS_BLOCK) - (tableSize << 18));
        // block header: 1 bit last block, 2 bits block type, 21 bits block size
        buffer.putInt(blockOffset, buffer.getInt(blockOffset) - (tableSize << 3));
        return Bytes.concat(
                Arrays.copyOf(buffer.array(), tableOffset),
                Arrays.copyOfRange(buffer.array(), tableOffset + tableSize, frame.length));
    }
}
