// Object storage for message bodies (raw MIME) and attachments.
//
// Content-addressable: the key IS the SHA-256 of the bytes. The same 10 MB PDF sent by two
// users, or to 50 recipients, is stored exactly once.
import { createHash } from 'node:crypto';
import { gunzipSync, gzipSync } from 'node:zlib';
import { GetObjectCommand, HeadObjectCommand, PutObjectCommand } from '@aws-sdk/client-s3';

export const sha256 = (buf) => createHash('sha256').update(buf).digest('hex');

export class BlobStore {
  constructor(s3, bucket) {
    this.s3 = s3;
    this.bucket = bucket;
  }

  async exists(key) {
    try {
      await this.s3.send(new HeadObjectCommand({ Bucket: this.bucket, Key: key }));
      return true;
    } catch (err) {
      if (err.$metadata?.httpStatusCode === 404 || err.name === 'NotFound') return false;
      throw err;
    }
  }

  /** Store bytes under their hash. Returns {key, sha, size, deduplicated}. Compressed at rest. */
  async putContent(prefix, buf, contentType = 'application/octet-stream') {
    const sha = sha256(buf);
    const key = `${prefix}/${sha.slice(0, 2)}/${sha}`;
    if (await this.exists(key)) return { key, sha, size: buf.length, deduplicated: true };
    await this.s3.send(new PutObjectCommand({
      Bucket: this.bucket, Key: key, Body: gzipSync(buf), ContentType: contentType, ContentEncoding: 'gzip',
    }));
    return { key, sha, size: buf.length, deduplicated: false };
  }

  async get(key) {
    const res = await this.s3.send(new GetObjectCommand({ Bucket: this.bucket, Key: key }));
    return gunzipSync(Buffer.from(await res.Body.transformToByteArray()));
  }
}
