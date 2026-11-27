/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 * Clean-room pure-Java implementation of the Eclipse Zenoh 1.x wire protocol.
 */
package io.mdudel.zenoh.router.wire.messages;

import io.mdudel.zenoh.router.wire.ConsolidationMode;
import io.mdudel.zenoh.router.wire.Encoding;
import io.mdudel.zenoh.router.wire.Extension;
import io.mdudel.zenoh.router.wire.RBuf;
import io.mdudel.zenoh.router.wire.WBuf;

import java.util.ArrayList;
import java.util.List;

/**
 * The Zenoh zenoh-level QUERY message ({@code id = 0x03}), carried as the body
 * of a {@link Request}.
 *
 * <p>Wire layout ({@code commons/zenoh-protocol/src/zenoh/query.rs}):</p>
 * <pre>
 *   7 6 5 4 3 2 1 0
 *  +-+-+-+-+-+-+-+-+
 *  |Z|P|C|  QUERY  |    header byte: id=0x03 | C(0x20) | P(0x40) | Z(0x80)
 *  +-+-+-+---------+
 *  % consolidation %    if C==1: varint ConsolidationMode
 *  +---------------+
 *  ~ ps: &lt;u8;z16&gt;  ~    if P==1: length-prefixed UTF-8 selector parameters
 *  +---------------+
 *  ~  [qry_exts]   ~    if Z==1: SourceInfo(0x1), QueryBody(0x3), Attachment(0x5)
 *  +---------------+
 * </pre>
 */
public record Query(
        ConsolidationMode consolidation,
        String            parameters,
        List<Extension>   extensions) {

    /** Body id byte for QUERY. */
    public static final int ID     = 0x03;
    /** C flag: 1 = non-default ConsolidationMode present. */
    public static final int FLAG_C = 0x20;
    /** P flag: 1 = non-empty selector parameters string present. */
    public static final int FLAG_P = 0x40;
    /** Z flag: 1 = extension chain follows. */
    public static final int FLAG_Z = 0x80;

    /** Extension id for SourceInfo (ZBuf, non-mandatory). */
    public static final int EXT_SOURCE_INFO = 0x01;
    /** Extension id for QueryBody ValueType (ZBuf, non-mandatory). */
    public static final int EXT_BODY        = 0x03;
    /** Extension id for Attachment (ZBuf, non-mandatory). */
    public static final int EXT_ATTACHMENT  = 0x05;

    /** Default empty query (AUTO consolidation, empty parameters, no extensions). */
    public static final Query EMPTY = new Query(ConsolidationMode.DEFAULT, "", List.of());

    /** Decoded optional query value payload + encoding carried in extension {@code 0x03}. */
    public record QueryValue(Encoding encoding, byte[] payload) {
        public QueryValue {
            encoding = encoding == null ? Encoding.EMPTY : encoding;
            payload  = payload  == null ? new byte[0]    : payload.clone();
        }
    }

    public Query {
        consolidation = consolidation == null ? ConsolidationMode.DEFAULT : consolidation;
        parameters    = parameters    == null ? ""                        : parameters;
        extensions    = extensions    == null ? List.of()                 : List.copyOf(extensions);
    }

    public static Query ofParameters(String parameters) {
        return new Query(ConsolidationMode.DEFAULT, parameters, List.of());
    }

    public static Query ofParametersAndBody(String parameters, Encoding encoding, byte[] payload) {
        List<Extension> exts = new ArrayList<>(1);
        if (payload != null) {
            WBuf bodyBuf = new WBuf(payload.length + 8);
            (encoding == null ? Encoding.EMPTY : encoding).encode(bodyBuf);
            bodyBuf.bytes(payload);
            exts.add(Extension.zbuf(EXT_BODY, false, bodyBuf.toByteArray()));
        }
        return new Query(ConsolidationMode.DEFAULT, parameters, exts);
    }

    /** Extract optional {@link QueryValue} from extension {@link #EXT_BODY}, or {@code null} if absent. */
    public QueryValue bodyValue() {
        for (Extension e : extensions) {
            if (e.id() == EXT_BODY && e.encoding() == Extension.Encoding.ZBUF) {
                RBuf r = new RBuf(e.asZBuf());
                Encoding enc = Encoding.decode(r);
                byte[] pl = r.bytes(r.remaining());
                return new QueryValue(enc, pl);
            }
        }
        return null;
    }

    public void encode(WBuf w) {
        boolean c = !consolidation.isDefault();
        boolean p = !parameters.isEmpty();
        boolean z = !extensions.isEmpty();
        w.u8(ID | (c ? FLAG_C : 0) | (p ? FLAG_P : 0) | (z ? FLAG_Z : 0));
        if (c) w.varInt(consolidation.wireValue);
        if (p) w.lenString(parameters);
        if (z) Extension.writeAll(extensions, w);
    }

    public byte[] encode() {
        WBuf w = new WBuf(32 + parameters.length());
        encode(w);
        return w.toByteArray();
    }

    public static Query decode(byte[] data) {
        return decode(new RBuf(data));
    }

    public static Query decode(RBuf r) {
        int header = r.u8();
        int id = header & 0x1F;
        if (id != ID) {
            throw new IllegalArgumentException(
                    "Query.decode: expected id 0x" + Integer.toHexString(ID)
                            + " got 0x" + Integer.toHexString(id));
        }
        ConsolidationMode cons = (header & FLAG_C) != 0
                ? ConsolidationMode.fromWire(r.varInt())
                : ConsolidationMode.DEFAULT;
        String params = (header & FLAG_P) != 0 ? r.lenString() : "";
        List<Extension> exts = (header & FLAG_Z) != 0 ? Extension.readAll(r) : List.of();
        return new Query(cons, params, exts);
    }
}
