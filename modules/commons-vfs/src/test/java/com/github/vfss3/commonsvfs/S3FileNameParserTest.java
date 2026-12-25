package com.github.vfss3.commonsvfs;

import static org.apache.commons.vfs2.FileType.FOLDER;
import static org.apache.commons.vfs2.FileType.IMAGINARY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.github.vfss3.commonsvfs.parser.S3FileNameParser;
import org.apache.commons.vfs2.FileName;
import org.apache.commons.vfs2.FileSystemException;
import org.apache.commons.vfs2.FileType;
import org.assertj.core.api.AssertDelegateTarget;
import org.junit.jupiter.api.Test;

/**
 * @author <A href="mailto:alexey at abashev dot ru">Alexey Abashev</A>
 */
final class S3FileNameParserTest {
    @Test
    void checkHostedStyleUrl() throws FileSystemException {
        assertThat(parse("s3://bucket.s3.amazonaws.com"))
                .hasEndpoint("s3.amazonaws.com")
                .hasPathPrefix("bucket")
                .hasType(FOLDER);

        assertThat(parse("s3://bucket.s3.eu-west-1.amazonaws.com"))
                .hasEndpoint("s3.eu-west-1.amazonaws.com")
                .hasPathPrefix("bucket")
                .hasType(FOLDER);

        assertThat(parse("s3://bucket.s3.eu-west-1.amazonaws.com/some_file"))
                .hasEndpoint("s3.eu-west-1.amazonaws.com")
                .hasPathPrefix("bucket")
                .hasType(IMAGINARY);

        assertThat(parse("s3://bucket.s3.eu-west-1.amazonaws.com/some file"))
                .hasEndpoint("s3.eu-west-1.amazonaws.com")
                .hasPathPrefix("bucket")
                .hasType(IMAGINARY);

        assertThat(parse("s3://s3-tests.storage.yandexcloud.net/some_file"))
                .hasEndpoint("storage.yandexcloud.net")
                .hasPathPrefix(null)
                .hasType(IMAGINARY);

        assertThat(parse("s3://s3-tests.storage.yandexcloud.net/some file"))
                .hasEndpoint("storage.yandexcloud.net")
                .hasPathPrefix(null)
                .hasType(IMAGINARY);

        assertThat(parse("s3://s3-tests.oss-cn-beijing.aliyuncs.com/some_file"))
                .hasEndpoint("oss-cn-beijing.aliyuncs.com")
                .hasPathPrefix(null)
                .hasSigningRegion("cn-beijing")
                .hasType(IMAGINARY);

        assertThat(parse("s3://s3-tests.oss-cn-beijing.aliyuncs.com/some file"))
                .hasEndpoint("oss-cn-beijing.aliyuncs.com")
                .hasPathPrefix(null)
                .hasSigningRegion("cn-beijing")
                .hasType(IMAGINARY);

        assertThat(parse("s3://s3-tests2.ams3.digitaloceanspaces.com/some file"))
                .hasEndpoint("ams3.digitaloceanspaces.com")
                .hasPathPrefix(null)
                .hasSigningRegion("ams3")
                .hasType(IMAGINARY);

        assertThat(parse("s3://s3-tests.obs.ru-moscow-1.hc.sbercloud.ru/some file"))
                .hasEndpoint("obs.ru-moscow-1.hc.sbercloud.ru")
                .hasPathPrefix(null)
                .hasSigningRegion("ru-moscow-1")
                .hasType(IMAGINARY);
    }

    @Test
    void checkPathStyleUrl() throws FileSystemException {
        assertThat(parse("s3://s3.amazonaws.com/bucket"))
                .hasEndpoint("s3.amazonaws.com")
                .hasPathPrefix("bucket");

        assertThat(parse("s3://s3.eu-west-1.amazonaws.com/bucket"))
                .hasEndpoint("s3.eu-west-1.amazonaws.com")
                .hasPathPrefix("bucket")
                .hasType(FOLDER);

        assertThat(parse("s3://s3.eu-west-1.amazonaws.com/bucket"))
                .hasEndpoint("s3.eu-west-1.amazonaws.com")
                .hasPathPrefix("bucket")
                .hasType(FOLDER);

        assertThat(parse("s3://s3.eu-west-1.amazonaws.com/bucket/gggg"))
                .hasEndpoint("s3.eu-west-1.amazonaws.com")
                .hasPathPrefix("bucket")
                .hasType(IMAGINARY)
                .hasPath("/gggg");

        assertThat(parse("s3://s3.eu-west-1.amazonaws.com/bucket/concurrent/"))
                .hasEndpoint("s3.eu-west-1.amazonaws.com")
                .hasPathPrefix("bucket")
                .hasType(IMAGINARY)
                .hasPath("/concurrent");

        assertThat(parse("s3://s3.eu-central-1.amazonaws.com/bucket/concurrent/"))
                .hasEndpoint("s3.eu-central-1.amazonaws.com")
                .hasPathPrefix("bucket")
                .hasType(IMAGINARY)
                .hasPath("/concurrent");

        assertThat(parse("s3://s3.eu-central-1.amazonaws.com/bucket/conc urrent/"))
                .hasEndpoint("s3.eu-central-1.amazonaws.com")
                .hasPathPrefix("bucket")
                .hasType(IMAGINARY)
                .hasPath("/conc urrent");

        assertThat(parse("s3://frifqsbag2em.compat.objectstorage.eu-frankfurt-1.oraclecloud.com/s3-tests//some file"))
                .hasEndpoint("frifqsbag2em.compat.objectstorage.eu-frankfurt-1.oraclecloud.com")
                .hasPathPrefix("s3-tests")
                .hasSigningRegion("eu-frankfurt-1")
                .hasType(IMAGINARY);
    }

    @Test
    void checkAliyunPathStyleUrl() {
        assertThrows(FileSystemException.class, () -> {
            parse("s3://oss-cn-beijing.aliyuncs.com/test-bucket/some-file");
        });
    }

    @Test
    void checkLocalStackUrl() throws FileSystemException {
        assertThat(parse("s3://localhost:4572/bucket"))
                .hasEndpoint("localhost:4572")
                .hasPathPrefix("bucket");
    }

    @Test
    void checkRegionParsing() throws FileSystemException {
        assertThat(parse("s3://s3.eu-west-1.amazonaws.com/bucket")).hasSigningRegion("eu-west-1");

        assertThat(parse("s3://s3.amazonaws.com/bucket")).hasSigningRegion("us-east-1");

        assertThat(parse("s3://bucket.s3.eu-west-1.amazonaws.com")).hasSigningRegion("eu-west-1");

        assertThat(parse("s3://s3-tests.storage.yandexcloud.net")).hasSigningRegion("ru-central1");

        assertThat(parse("s3://s3-tests.oss.aliyuncs.com")).hasSigningRegion("cn-hangzhou");
    }

    @Test
    void checkBrokenUrls() throws FileSystemException {
        assertThat(parse("s3://s3.eu-west-1.amazonaws.com/s3-tests//big_file.iso"))
                .hasEndpoint("s3.eu-west-1.amazonaws.com")
                .hasPathPrefix("s3-tests")
                .hasPath("/big_file.iso");

        assertThat(parse("s3://s3.eu-west-1.amazonaws.com///////s3-tests///////big_file.iso"))
                .hasEndpoint("s3.eu-west-1.amazonaws.com")
                .hasPathPrefix("s3-tests")
                .hasPath("/big_file.iso");

        assertThat(parse("s3://s3-tests.storage.yandexcloud.net////////s3-tests///////big_file.iso"))
                .hasEndpoint("storage.yandexcloud.net")
                .hasUrlPrefix("s3-tests")
                .hasPathPrefix(null)
                .hasPath("/s3-tests/big_file.iso");

        assertThat(parse("s3://s3-tests.storage.yandexcloud.net"))
                .hasEndpoint("storage.yandexcloud.net")
                .hasUrlPrefix("s3-tests")
                .hasPathPrefix(null)
                .hasPath("/");

        assertThat(parse("s3://s3-tests.storage.yandexcloud.net//"))
                .hasEndpoint("storage.yandexcloud.net")
                .hasUrlPrefix("s3-tests")
                .hasPathPrefix(null)
                .hasPath("/");

        assertThat(parse("s3://s3-tests.oss.aliyuncs.com////////s3-tests///////big_file.iso"))
                .hasEndpoint("oss.aliyuncs.com")
                .hasUrlPrefix(null)
                .hasPathPrefix(null)
                .hasPath("/s3-tests/big_file.iso");
    }

    @Test
    void wrongKeys() {
        assertThrows(FileSystemException.class, () -> parse("s3://access@bucket.s3.amazonaws.com"));
    }

    @Test
    void checkCredentials() throws FileSystemException {
        assertThat(parse("s3://access:secret@bucket.s3.amazonaws.com"))
                .hasEndpoint("s3.amazonaws.com")
                .hasPathPrefix("bucket")
                .hasType(FOLDER);

        assertThat(parse("s3://access:secret:cn-north-1@bucket.s3.amazonaws.com"))
                .hasEndpoint("s3.cn-north-1.amazonaws.com")
                .hasPathPrefix("bucket")
                .hasType(FOLDER)
                .hasSigningRegion("cn-north-1");
    }

    @Test
    void checkSpecialCharactersInPath() throws FileSystemException {
        S3FileNameParser parser = new S3FileNameParser();

        FileName special =
                parser.parseUri(null, null, "s3://bucket.s3.amazonaws.com/dir/report [2026]#1?v=2&ok=100%25.txt");
        assertThat(new S3FileNameAssert(special))
                .hasEndpoint("s3.amazonaws.com")
                .hasPathPrefix("bucket")
                .hasPath("/dir/report [2026]#1?v=2&ok=100%25.txt")
                .hasS3Key(FileType.FILE, "dir/report [2026]#1?v=2&ok=100%.txt")
                .hasType(IMAGINARY);
        assertThat(((S3FileName) parser.parseUri(null, null, special.getURI())).getS3KeyAs(FileType.FILE))
                .isEqualTo(((S3FileName) special).getS3KeyAs(FileType.FILE));

        FileName plusAndBraces =
                parser.parseUri(null, null, "s3://s3.eu-west-1.amazonaws.com/bucket/folder+name/file{1}.txt");
        assertThat(new S3FileNameAssert(plusAndBraces))
                .hasEndpoint("s3.eu-west-1.amazonaws.com")
                .hasPathPrefix("bucket")
                .hasPath("/folder+name/file{1}.txt")
                .hasS3Key(FileType.FILE, "folder+name/file{1}.txt")
                .hasType(IMAGINARY);
        assertThat(((S3FileName) parser.parseUri(null, null, plusAndBraces.getURI())).getS3KeyAs(FileType.FILE))
                .isEqualTo(((S3FileName) plusAndBraces).getS3KeyAs(FileType.FILE));

        FileName base = parser.parseUri(null, null, "s3://bucket.s3.amazonaws.com/parent");
        FileName child = parser.parseUri(null, base, base.getRootURI() + "/parent/child [1]#a%25b.txt");
        assertThat(new S3FileNameAssert(child))
                .hasPath("/parent/child [1]#a%25b.txt")
                .hasS3Key(FileType.FILE, "parent/child [1]#a%b.txt")
                .hasType(IMAGINARY);
        assertThat(((S3FileName) parser.parseUri(null, base, child.getURI())).getS3KeyAs(FileType.FILE))
                .isEqualTo(((S3FileName) child).getS3KeyAs(FileType.FILE));
    }

    @Test
    void checkEncodedCharactersInPath() throws FileSystemException {
        assertThat(parse("s3://bucket.s3.amazonaws.com/dir%20x/a%23b.txt"))
                .hasPath("/dir x/a#b.txt")
                .hasS3Key(FileType.FILE, "dir x/a#b.txt");

        assertThat(parse("s3://bucket.s3.amazonaws.com/a%2520b.txt"))
                .hasPath("/a%2520b.txt")
                .hasS3Key(FileType.FILE, "a%20b.txt");

        assertThrows(FileSystemException.class, () -> parse("s3://bucket.s3.amazonaws.com/100%.txt"));
    }

    @Test
    void checkQueryAndFragmentWithoutPath() throws FileSystemException {
        assertThat(parse("s3://bucket.s3.amazonaws.com?endpoint=https://storage.yandexcloud.net"))
                .hasPathPrefix("bucket")
                .hasPath("/")
                .hasType(FOLDER);

        assertThat(parse("s3://bucket.s3.amazonaws.com#a/b"))
                .hasPathPrefix("bucket")
                .hasPath("/")
                .hasType(FOLDER);

        assertThrows(
                FileSystemException.class,
                () -> parse("s3://my-bucket?region=ru-central1&endpoint=https://storage.yandexcloud.net"));
    }

    private S3FileNameAssert parse(String url) throws FileSystemException {
        return new S3FileNameAssert(new S3FileNameParser().parseUri(null, null, url));
    }

    private static class S3FileNameAssert implements AssertDelegateTarget {
        private final S3FileName file;

        S3FileNameAssert(FileName file) {
            this.file = (S3FileName) file;
        }

        S3FileNameAssert hasEndpoint(String value) {
            assertThat(file.getEndpoint()).isEqualTo(value);

            return this;
        }

        S3FileNameAssert hasPathPrefix(String value) {
            assertThat(file.getPathPrefix()).isEqualTo(value);

            return this;
        }

        S3FileNameAssert hasUrlPrefix(String value) {
            assertThat(file.getUrlPrefix()).isEqualTo(value);

            return this;
        }

        S3FileNameAssert hasType(FileType type) {
            assertThat(file.getType()).isEqualTo(type);

            return this;
        }

        S3FileNameAssert hasPath(String value) {
            assertThat(file.getPath()).isEqualTo(value);

            return this;
        }

        S3FileNameAssert hasS3Key(FileType type, String value) throws FileSystemException {
            assertThat(file.getS3KeyAs(type)).isEqualTo(value);

            return this;
        }

        S3FileNameAssert hasSigningRegion(String value) {
            assertThat(file.getSigningRegion()).isEqualTo(value);

            return this;
        }
    }
}
