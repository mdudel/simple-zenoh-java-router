/*
 * Copyright 2026 the simple-zenoh-java-router contributors.
 * Licensed under the Apache License, Version 2.0. See LICENSE.
 */
package io.mdudel.zenoh.router.wire.messages;

import io.mdudel.zenoh.router.wire.ConsolidationMode;
import io.mdudel.zenoh.router.wire.Encoding;
import io.mdudel.zenoh.router.wire.Extension;
import io.mdudel.zenoh.router.wire.QueryTarget;
import io.mdudel.zenoh.router.wire.RBuf;
import io.mdudel.zenoh.router.wire.Timestamp;
import io.mdudel.zenoh.router.wire.WBuf;
import io.mdudel.zenoh.router.wire.WhatAmI;
import io.mdudel.zenoh.router.wire.ZenohId;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RouterWireCodecsRoundTripTest {

    @Test
    void initAndOpenBidirectionalRoundTripWithSizeAndSeconds() {
        ZenohId clientZid = ZenohId.random();
        ZenohId routerZid = ZenohId.random();

        Init.InitSyn syn = new Init.InitSyn(
                Init.PROTOCOL_VERSION,
                WhatAmI.CLIENT,
                clientZid,
                Init.DEFAULT_RESOLUTION_BYTE,
                32_768,
                List.of(Extension.z64(Init.EXT_PATCH, false, 1L)));
        Init.InitSyn decodedSyn = Init.InitSyn.decode(syn.encode());
        assertEquals(Init.PROTOCOL_VERSION, decodedSyn.version());
        assertEquals(WhatAmI.CLIENT, decodedSyn.whatAmI());
        assertEquals(clientZid, decodedSyn.zid());
        assertEquals(Init.DEFAULT_RESOLUTION_BYTE, decodedSyn.sniByteOrMinus1());
        assertEquals(32_768, decodedSyn.batchSizeOrMinus1());

        byte[] cookie = "opaque-cookie".getBytes(StandardCharsets.US_ASCII);
        Init.InitAck ack = new Init.InitAck(
                Init.PROTOCOL_VERSION,
                WhatAmI.ROUTER,
                routerZid,
                Init.DEFAULT_RESOLUTION_BYTE,
                16_384,
                cookie,
                List.of());
        Init.InitAck decodedAck = Init.InitAck.decode(ack.encode());
        assertEquals(routerZid, decodedAck.zid());
        assertEquals(16_384, decodedAck.batchSizeOrMinus1());
        assertArrayEquals(cookie, decodedAck.cookie());

        Open.OpenSyn openSyn = new Open.OpenSyn(10_000L, 42L, cookie, List.of());
        Open.OpenSyn decodedOpenSyn = Open.OpenSyn.decode(openSyn.encode());
        assertEquals(10_000L, decodedOpenSyn.leaseMillis());
        assertEquals(42L, decodedOpenSyn.initialSn());
        assertArrayEquals(cookie, decodedOpenSyn.cookie());

        Open.OpenAck openAckSec = new Open.OpenAck(15L, true, 7L, List.of());
        Open.OpenAck decodedOpenAck = Open.OpenAck.decode(openAckSec.encode());
        assertTrue(decodedOpenAck.leaseInSeconds());
        assertEquals(15_000L, decodedOpenAck.leaseMillis());
    }

    @Test
    void fragmentSplitAndReassemblePreservesLargePayload() throws Exception {
        byte[] original = new byte[150_000];
        for (int i = 0; i < original.length; i++) {
            original[i] = (byte) ((i * 31) ^ (i >>> 8));
        }
        AtomicLong sn = new AtomicLong(10);
        List<byte[]> batches = Fragment.split(original, 4096, true, true, sn::getAndIncrement);
        assertTrue(batches.size() > 30);

        ByteArrayOutputStream reassembled = new ByteArrayOutputStream();
        for (int i = 0; i < batches.size(); i++) {
            byte[] b = batches.get(i);
            assertTrue(b.length <= 4096);
            Fragment f = Fragment.decode(b);
            assertTrue(f.reliable());
            assertEquals(i == 0, f.isFirst());
            assertEquals(i < batches.size() - 1, f.more());
            reassembled.write(f.payload());
        }
        assertArrayEquals(original, reassembled.toByteArray());
    }

    @Test
    void multiMessageFrameSelfDelimitsPutDelQueryReplyErrResponseFinalAndOam() {
        Timestamp ts = new Timestamp(0x123456789ABCDEF0L, ZenohId.random());
        Push pPut = Push.ofPut("a/b", Put.ofString("val"));
        Push pDel = Push.ofDel("a/b", Del.ofTimestamp(ts));

        Query q = Query.ofParametersAndBody(
                "limit=5",
                Encoding.of(Encoding.ID_APPLICATION_JSON),
                "{\"filter\":1}".getBytes(StandardCharsets.UTF_8));
        q = new Query(ConsolidationMode.LATEST, q.parameters(), q.extensions());
        Request req = Request.ofQuery(99L, "svc/items", q, QueryTarget.ALL_COMPLETE, 2_500L);

        Response respPut = Response.ofReply(99L, "svc/items/1", Reply.ofPut(Put.ofString("item1")));
        Response respDel = Response.ofReply(99L, "svc/items/2", Reply.ofDel(Del.EMPTY));
        Response respErr = Response.ofErr(99L, "svc/items", Err.ofString("boom"));
        ResponseFinal rf = ResponseFinal.of(99L);
        NetworkOam oam = new NetworkOam(3L, Extension.Encoding.Z64, 777L, null, List.of());

        WBuf frameBody = new WBuf(512);
        pPut.encode(frameBody);
        pDel.encode(frameBody);
        req.encode(frameBody);
        respPut.encode(frameBody);
        respDel.encode(frameBody);
        respErr.encode(frameBody);
        rf.encode(frameBody);
        oam.encode(frameBody);

        Frame frame = new Frame(1L, true, List.of(), frameBody.toByteArray());
        Frame decodedFrame = Frame.decode(frame.encode());
        RBuf r = new RBuf(decodedFrame.payload());

        Push dPut = Push.decode(r);
        assertTrue(dPut.isPut());
        assertEquals("val", new String(dPut.decodePut().payload(), StandardCharsets.UTF_8));

        Push dDel = Push.decode(r);
        assertTrue(dDel.isDel());
        assertEquals(ts, dDel.decodeDel().timestamp());

        Request dReq = Request.decode(r);
        assertEquals(99L, dReq.requestId());
        assertEquals(QueryTarget.ALL_COMPLETE, dReq.target());
        assertEquals(2_500L, dReq.timeoutMillisOrDefault(0));
        assertEquals(ConsolidationMode.LATEST, dReq.query().consolidation());
        assertEquals("limit=5", dReq.query().parameters());
        assertNotNull(dReq.query().bodyValue());
        assertEquals("{\"filter\":1}", new String(dReq.query().bodyValue().payload(), StandardCharsets.UTF_8));

        Response dRespPut = Response.decode(r);
        assertTrue(dRespPut.isReply());
        assertTrue(dRespPut.reply().isPut());

        Response dRespDel = Response.decode(r);
        assertTrue(dRespDel.isReply());
        assertTrue(dRespDel.reply().isDel());

        Response dRespErr = Response.decode(r);
        assertTrue(dRespErr.isErr());
        assertEquals("boom", new String(dRespErr.err().payload(), StandardCharsets.UTF_8));

        ResponseFinal dRf = ResponseFinal.decode(r);
        assertEquals(99L, dRf.requestId());

        NetworkOam dOam = NetworkOam.decode(r);
        assertEquals(777L, dOam.z64Body());
        assertFalse(r.hasMore());
    }

    @Test
    void queryableInfoPacksCompleteAndDistanceExactToSpec() {
        DeclareQueryable dq = DeclareQueryable.ofKeyExpr(12L, "calc/**", true, 513);
        Declare wrapped = new Declare(null, List.of(), Declare.Body.of(dq));
        Declare decoded = Declare.decode(wrapped.encode());
        DeclareQueryable.QueryableInfo info = decoded.body().asDeclareQueryable().queryableInfo();
        assertTrue(info.complete());
        assertEquals(513, info.distance());

        TransportOam toam = new TransportOam(5L, Extension.Encoding.ZBUF, 0L, new byte[]{1, 2, 3}, List.of());
        assertArrayEquals(new byte[]{1, 2, 3}, TransportOam.decode(toam.encode()).zbufBody());
    }
}
