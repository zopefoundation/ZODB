##############################################################################
#
# Copyright (c) 2001, 2002 Zope Foundation and Contributors.
# All Rights Reserved.
#
# This software is subject to the provisions of the Zope Public License,
# Version 2.1 (ZPL).  A copy of the ZPL should accompany this distribution.
# THIS SOFTWARE IS PROVIDED "AS IS" AND ANY AND ALL EXPRESS OR IMPLIED
# WARRANTIES ARE DISCLAIMED, INCLUDING, BUT NOT LIMITED TO, THE IMPLIED
# WARRANTIES OF TITLE, MERCHANTABILITY, AGAINST INFRINGEMENT, AND FITNESS
# FOR A PARTICULAR PURPOSE
#
##############################################################################
"""Support for database export and import."""

import logging
import os
import shutil
from io import BytesIO
from tempfile import TemporaryFile

from ZODB._compat import PersistentPickler
from ZODB._compat import Unpickler
from ZODB._compat import _protocol
from ZODB.blob import Blob
from ZODB.interfaces import IBlobStorage
from ZODB.POSException import ExportError
from ZODB.serialize import referencesf
from ZODB.utils import cp
from ZODB.utils import mktemp
from ZODB.utils import p64
from ZODB.utils import u64


logger = logging.getLogger('ZODB.ExportImport')


class ExportImport:

    def exportFile(self, oid, f=None, bufsize=64 * 1024):
        if f is None:
            f = TemporaryFile(prefix="EXP")
        elif isinstance(f, str):
            f = open(f, 'w+b')
        f.write(b'ZEXP')
        oids = [oid]
        done_oids = {}
        load = self._storage.load
        supports_blobs = IBlobStorage.providedBy(self._storage)
        while oids:
            oid = oids.pop(0)
            if oid in done_oids:
                continue
            done_oids[oid] = True
            try:
                p, serial = load(oid)
            except:  # noqa: E722 do not use bare 'except'
                logger.debug("broken reference for oid %s", repr(oid),
                             exc_info=True)
            else:
                referencesf(p, oids)
                f.writelines([oid, p64(len(p)), p])

                if supports_blobs:
                    if not isinstance(self._reader.getGhost(p), Blob):
                        continue  # not a blob

                    blobfilename = self._storage.loadBlob(oid, serial)
                    f.write(blob_begin_marker)
                    f.write(p64(os.stat(blobfilename).st_size))
                    blobdata = open(blobfilename, "rb")
                    cp(blobdata, f, bufsize=bufsize)
                    blobdata.close()

        f.write(export_end_marker)
        return f

    def importFile(self, f, clue='', customImporters=None):
        # This is tricky, because we need to work in a transaction!

        if isinstance(f, str):
            with open(f, 'rb') as fp:
                return self.importFile(fp, clue=clue,
                                       customImporters=customImporters)

        magic = f.read(4)
        if magic != b'ZEXP':
            if customImporters and magic in customImporters:
                f.seek(0)
                return customImporters[magic](self, f, clue)
            raise ExportError("Invalid export header")

        try:
            f.seek(f.tell())
        except (AttributeError, OSError):
            with TemporaryFile(prefix="IMP") as seekable:
                seekable.write(magic)
                shutil.copyfileobj(f, seekable)
                seekable.seek(0)
                return self.importFile(
                    seekable,
                    clue=clue,
                    customImporters=customImporters,
                )

        t = self.transaction_manager.get()
        if clue:
            t.note(clue)

        return_oid_list = []
        self._import = f, return_oid_list
        self._register()
        t.savepoint(optimistic=True)
        # Return the root imported object.
        if return_oid_list:
            return self.get(return_oid_list[0])
        else:
            return None

    def _importDuringCommit(self, transaction, f, return_oid_list):
        """Import data during two-phase commit.

        Invoked by the transaction manager mid commit.
        Appends one item, the OID of the first object created,
        to return_oid_list.
        """
        oids = {}

        # IMPORTANT: This code should be consistent with the code in
        # serialize.py. Weak references whose target is part of the export
        # are remapped like strong references. Other extended references
        # (multi-database references and weak references to objects not
        # included in the export) are preserved as-is and not remapped.
        source_ooid = None
        exported_oids = self._exported_oids(f)
        warned_records = set()

        def persistent_load(ooid):
            """Remap a persistent id to a new ID and create a ghost for it."""

            if isinstance(ooid, list):
                if len(ooid) == 1:
                    weak_args = ooid
                elif len(ooid) == 2 and ooid[0] == 'w':
                    weak_args = ooid[1]
                else:
                    weak_args = None
                if weak_args is not None and len(weak_args) == 1:
                    target_ooid = weak_args[0]
                    if not isinstance(target_ooid, bytes):
                        assert isinstance(target_ooid, str)
                        target_ooid = target_ooid.encode('ascii')
                    if target_ooid in exported_oids:
                        if target_ooid in oids:
                            oid = oids[target_ooid]
                            if isinstance(oid, tuple):
                                oid = oid[0]
                        else:
                            oid = self._storage.new_oid()
                            oids[target_ooid] = oid
                        if len(ooid) == 1:
                            return Ghost([oid])
                        return Ghost(['w', (oid,)])

                # Cross-database and omitted weak references point outside the
                # export. Keep them unchanged.
                if source_ooid not in warned_records:
                    logger.warning(
                        "Preserving extended reference %r in exported object "
                        "record %r; the ZEXP does not include the target "
                        "object",
                        ooid,
                        source_ooid,
                    )
                    warned_records.add(source_ooid)
                return Ghost(ooid)

            klass = None
            if isinstance(ooid, tuple):
                ooid, klass = ooid

            if not isinstance(ooid, bytes):
                assert isinstance(ooid, str)
                # this happens when all bytes in the oid are < 0x80
                ooid = ooid.encode('ascii')

            if ooid in oids:
                oid = oids[ooid]
            else:
                if klass is None:
                    oid = self._storage.new_oid()
                else:
                    oid = self._storage.new_oid(), klass
                oids[ooid] = oid

            return Ghost(oid)

        while 1:
            header = f.read(16)
            if header == export_end_marker:
                break
            if len(header) != 16:
                raise ExportError("Truncated export file")

            # Extract header information
            ooid = header[:8]
            source_ooid = ooid
            length = u64(header[8:16])
            data = f.read(length)

            if len(data) != length:
                raise ExportError("Truncated export file")

            if oids:
                oid = oids[ooid]
                if isinstance(oid, tuple):
                    oid = oid[0]
            else:
                oids[ooid] = oid = self._storage.new_oid()
                return_oid_list.append(oid)

            if (b'blob' in data and
                    isinstance(self._reader.getGhost(data), Blob)):
                # Blob support

                # Make sure we have a (redundant, overly) blob marker.
                if f.read(len(blob_begin_marker)) != blob_begin_marker:
                    raise ValueError("No data for blob object")

                # Copy the blob data to a temporary file
                # and remember the name
                blob_len = u64(f.read(8))
                blob_filename = mktemp(self._storage.temporaryDirectory())
                blob_file = open(blob_filename, "wb")
                cp(f, blob_file, blob_len)
                blob_file.close()
            else:
                blob_filename = None

            pfile = BytesIO(data)
            unpickler = Unpickler(pfile)
            unpickler.persistent_load = persistent_load

            newp = BytesIO()
            pickler = PersistentPickler(persistent_id, newp, _protocol)

            pickler.dump(unpickler.load())
            pickler.dump(unpickler.load())
            data = newp.getvalue()

            if blob_filename is not None:
                self._storage.storeBlob(oid, None, data, blob_filename,
                                        '', transaction)
            else:
                self._storage.store(oid, None, data, '', transaction)

    def _exported_oids(self, f):
        """Return the object IDs included in an export and rewind it."""
        position = f.tell()
        exported_oids = set()
        try:
            while 1:
                header = f.read(16)
                if header == export_end_marker:
                    break
                if len(header) != 16:
                    raise ExportError("Truncated export file")

                length = u64(header[8:16])
                data = f.read(length)
                if len(data) != length:
                    raise ExportError("Truncated export file")
                exported_oids.add(header[:8])

                if (b'blob' in data and
                        isinstance(self._reader.getGhost(data), Blob)):
                    marker = f.read(len(blob_begin_marker))
                    if marker != blob_begin_marker:
                        raise ValueError("No data for blob object")
                    blob_len_data = f.read(8)
                    if len(blob_len_data) != 8:
                        raise ExportError("Truncated export file")
                    f.seek(u64(blob_len_data), 1)
        finally:
            f.seek(position)
        return exported_oids


export_end_marker = b'\377' * 16
blob_begin_marker = b'\000BLOBSTART'


class Ghost:
    __slots__ = ("oid",)

    def __init__(self, oid):
        self.oid = oid


def persistent_id(obj):
    if isinstance(obj, Ghost):
        return obj.oid
