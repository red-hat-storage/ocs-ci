import hashlib
import logging
import uuid

import pytest
from botocore.exceptions import ClientError

from ocs_ci.framework.testlib import MCGTest
from ocs_ci.framework.pytest_customization.marks import (
    mcg,
    red_squad,
    runs_on_provider,
    skipif_managed_service,
    tier2,
)
from ocs_ci.ocs.bucket_utils import (
    complete_multipart_upload,
    composite_sha512_b64,
    create_multipart_upload,
    s3_get_object,
    s3_get_object_attributes,
    s3_head_object,
    s3_put_object,
    sha512_b64,
)

logger = logging.getLogger(__name__)

# Each multipart part must be >= 5 MiB (S3 minimum part size) except the last.
PART_SIZE = 8 * 1024 * 1024
NUM_PARTS = 3


@mcg
@red_squad
@runs_on_provider
@skipif_managed_service
class TestChecksumSHA512(MCGTest):
    """
    Validate NooBaa S3 SHA512 flexible-checksum support for single-object PUTs
    and multipart uploads, including negative (corrupt / mismatched) cases.
    """

    @tier2
    @pytest.mark.polarion_id("OCS-8478")
    def test_sha512_checksum(self, mcg_obj, bucket_factory):
        """
        End-to-end SHA512 flexible-checksum coverage on a NooBaa bucket:

        Single object:
            1. Build a test body and compute its SHA512 ourselves (REF).
            2. PUT with the SHA512 checksum header -> 200, echoed == REF.
            3. Read the stored SHA512 back (HEAD + GetObjectAttributes:
               ChecksumSHA512 == REF, ChecksumType == FULL_OBJECT) and download
               the body to confirm the round-trip matches.

        Multipart:
            4. Split into 3x8MB parts and compute each part's SHA512.
            5. create-multipart-upload --checksum-algorithm SHA512; upload-part
               each with its SHA512; complete-multipart-upload supplying the
               part checksums.
            6. Read the object-level composite checksum back (consistent with
               ChecksumType) and download the body to verify the round-trip.

        Negative (corrupt / mismatched - scenarios 7, 8, 9):
            7/8. PUT supplying a SHA512 that does not match the body (equivalent
               to a byte corrupted in transit) -> rejected with HTTP 400
               BadDigest.
            9. List/HEAD afterward: the object was not created (HEAD -> 404),
               i.e. no silent accept of corrupt data.
        """
        bucket = bucket_factory(amount=1, interface="OC")[0].name

        # ------------------------------------------------------------------ #
        # Single object (steps 1-3)
        # ------------------------------------------------------------------ #
        single_key = "ObjKey-single-" + str(uuid.uuid4().hex)
        body = b"noobaa-sha512-single-" + uuid.uuid4().hex.encode() * 4096
        ref = sha512_b64(body)

        # 2. PUT with the SHA512 checksum header
        put_resp = s3_put_object(mcg_obj, bucket, single_key, body, ChecksumSHA512=ref)
        assert (
            put_resp["ResponseMetadata"]["HTTPStatusCode"] == 200
        ), "PUT with SHA512 checksum did not return 200"
        assert (
            put_resp.get("ChecksumSHA512") == ref
        ), f"PUT echoed checksum {put_resp.get('ChecksumSHA512')} != REF {ref}"

        # 3a. HEAD returns the stored checksum
        head = s3_head_object(mcg_obj, bucket, single_key, ChecksumMode="ENABLED")
        assert (
            head.get("ChecksumSHA512") == ref
        ), f"HEAD ChecksumSHA512 {head.get('ChecksumSHA512')} != REF {ref}"

        # 3b. GetObjectAttributes returns the checksum and its type
        attrs = s3_get_object_attributes(
            mcg_obj, bucket, single_key, ["Checksum", "ObjectSize"]
        )
        stored = attrs.get("Checksum", {}).get("ChecksumSHA512")
        assert (
            stored == ref
        ), f"GetObjectAttributes ChecksumSHA512 {stored} != REF {ref}"
        checksum_type = attrs.get("Checksum", {}).get("ChecksumType")
        assert (
            checksum_type == "FULL_OBJECT"
        ), f"Expected FULL_OBJECT checksum type for single PUT, got {checksum_type}"

        # 3c. GET round-trip integrity
        downloaded = s3_get_object(mcg_obj, bucket, single_key)["Body"].read()
        assert (
            sha512_b64(downloaded) == ref
        ), "Downloaded body SHA512 does not match the reference"

        # ------------------------------------------------------------------ #
        # Multipart (steps 4-6)
        # ------------------------------------------------------------------ #
        mp_key = "ObjKey-multipart-" + str(uuid.uuid4().hex)

        # 4. Build parts and compute per-part SHA512
        parts_data = [
            (uuid.uuid4().hex.encode() * (PART_SIZE // 32))[:PART_SIZE]
            for _ in range(NUM_PARTS)
        ]
        full_body = b"".join(parts_data)
        part_refs = [sha512_b64(p) for p in parts_data]
        raw_part_digests = [hashlib.sha512(p).digest() for p in parts_data]
        expected_composite = composite_sha512_b64(raw_part_digests)

        # 5a. create-multipart-upload --checksum-algorithm SHA512
        upload_id = create_multipart_upload(
            mcg_obj, bucket, mp_key, ChecksumAlgorithm="SHA512"
        )

        # 5b. upload-part each with its SHA512 (boto3 direct: the existing
        # upload_parts helper is awscli/pod based and does not echo checksums)
        completed_parts = []
        for idx, (data, part_ref) in enumerate(zip(parts_data, part_refs), start=1):
            resp = mcg_obj.s3_client.upload_part(
                Bucket=bucket,
                Key=mp_key,
                PartNumber=idx,
                UploadId=upload_id,
                Body=data,
                ChecksumSHA512=part_ref,
            )
            assert (
                resp.get("ChecksumSHA512") == part_ref
            ), f"Part {idx} echoed checksum {resp.get('ChecksumSHA512')} != {part_ref}"
            completed_parts.append(
                {
                    "ETag": resp["ETag"],
                    "PartNumber": idx,
                    "ChecksumSHA512": part_ref,
                }
            )

        # 5c. complete-multipart-upload supplying the part checksums
        complete = complete_multipart_upload(
            mcg_obj, bucket, mp_key, upload_id, completed_parts
        )
        assert (
            complete["ResponseMetadata"]["HTTPStatusCode"] == 200
        ), "complete-multipart-upload did not return 200"

        # 6a. Object-level composite checksum present and consistent with type
        mp_attrs = s3_get_object_attributes(
            mcg_obj, bucket, mp_key, ["Checksum", "ObjectParts", "ObjectSize"]
        )
        mp_checksum = mp_attrs.get("Checksum", {})
        mp_stored = mp_checksum.get("ChecksumSHA512")
        mp_type = mp_checksum.get("ChecksumType")
        assert (
            mp_stored
        ), "No object-level ChecksumSHA512 returned after multipart complete"
        logger.info(
            f"Multipart object checksum type={mp_type}, value={mp_stored}, "
            f"expected COMPOSITE={expected_composite}"
        )
        if mp_type == "COMPOSITE":
            assert mp_stored == expected_composite, (
                f"COMPOSITE checksum {mp_stored} != computed checksum-of-checksums "
                f"{expected_composite}"
            )
        elif mp_type == "FULL_OBJECT":
            # Open question #3: a FULL_OBJECT multipart object carries the
            # whole-object SHA512 with no part-count suffix.
            assert mp_stored == sha512_b64(
                full_body
            ), f"FULL_OBJECT checksum {mp_stored} != SHA512 of the whole body"
        else:
            raise AssertionError(f"Unexpected ChecksumType: {mp_type}")

        # 6b. GET round-trip integrity
        mp_downloaded = s3_get_object(mcg_obj, bucket, mp_key)["Body"].read()
        assert (
            mp_downloaded == full_body
        ), "Downloaded multipart body does not match source"

        # ------------------------------------------------------------------ #
        # Negative - mismatched / corrupt-in-transit checksum (steps 7-9)
        # ------------------------------------------------------------------ #
        bad_key = "ObjKey-mismatch-" + str(uuid.uuid4().hex)
        bad_body = b"genuine-body-" + uuid.uuid4().hex.encode() * 2048
        # Checksum of a *different* body -> mismatch against what is sent.
        wrong_checksum = sha512_b64(bad_body + b"corrupted-byte")

        with pytest.raises(ClientError) as exc_info:
            s3_put_object(
                mcg_obj, bucket, bad_key, bad_body, ChecksumSHA512=wrong_checksum
            )
        err_response = exc_info.value.response
        status = err_response["ResponseMetadata"]["HTTPStatusCode"]
        error_code = err_response["Error"]["Code"]
        error_message = err_response["Error"].get("Message", "")
        logger.info(
            f"Mismatch PUT rejected with {status} / {error_code}: {error_message}"
        )
        # A SHA512 that doesn't match the body must be rejected with the S3
        # canonical BadDigest / HTTP 400 - not silently stored.
        assert status == 400, f"Expected HTTP 400 for checksum mismatch, got {status}"
        assert (
            error_code == "BadDigest"
        ), f"Expected BadDigest for checksum mismatch, got {error_code}"

        # 9. Object must not have been created - no silent accept of corrupt data.
        with pytest.raises(ClientError) as head_exc:
            s3_head_object(mcg_obj, bucket, bad_key)
        assert (
            head_exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
        ), "Object was created despite a checksum mismatch"
