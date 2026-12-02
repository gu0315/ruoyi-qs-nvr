package com.ruoyi.zlm.service.impl;

import com.ruoyi.zlm.api.domain.RTPServerParam;
import com.ruoyi.zlm.common.InviteErrorCode;
import com.ruoyi.zlm.config.DynamicTask;
import com.ruoyi.zlm.config.UserSetting;
import com.ruoyi.zlm.domain.OpenRTPServerResult;
import com.ruoyi.zlm.domain.SSRCInfo;
import com.ruoyi.zlm.hook.Hook;
import com.ruoyi.zlm.hook.HookSubscribe;
import com.ruoyi.zlm.hook.HookType;
import com.ruoyi.zlm.service.ErrorCallback;
import com.ruoyi.zlm.service.IMediaServerService;
import com.ruoyi.zlm.service.IReceiveRtpServerService;
import com.ruoyi.zlm.session.SSRCFactory;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Lazy;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;

/**
 * @FileName RtpServerServiceImpl
 * @Description
 * @Author fengcheng
 * @date 2026-04-07
 **/
@Slf4j
@Service
public class RtpServerServiceImpl implements IReceiveRtpServerService {

    @Autowired
    private SSRCFactory ssrcFactory;

    @Autowired
    private DynamicTask dynamicTask;

    @Autowired
    private HookSubscribe subscribe;

    @Autowired
    private UserSetting userSetting;

    @Autowired
    @Lazy
    private IMediaServerService mediaServerService;

    /**
     * 正在等待流到达的收流请求，key: mediaServerId:streamId
     */
    private final Map<String, PendingOpen> pendingOpens = new ConcurrentHashMap<>();

    @Override
    public SSRCInfo openRTPServer(RTPServerParam rtpServerParam, ErrorCallback<OpenRTPServerResult> callback) {
        if (callback == null) {
            log.warn("[开启RTP收流] 失败，回调为NULL");
            return null;
        }
        if (rtpServerParam.getMediaServer() == null) {
            log.warn("[开启RTP收流] 失败，媒体节点为NULL");
            return null;
        }

        if (rtpServerParam.isSsrcCheck() && rtpServerParam.getTcpMode() > 0) {
            // 目前zlm不支持 tcp模式更新ssrc，暂时关闭ssrc校验
            log.warn("[openRTPServer] 平台对接时下级可能自定义ssrc，但是tcp模式zlm收流目前无法更新ssrc，可能收流超时，此时请使用udp收流或者关闭ssrc校验");
        }

        int rtpServerPort = mediaServerService.createRTPServer(
                rtpServerParam.getMediaServer(),
                rtpServerParam.getApp(),
                rtpServerParam.getStreamId(),
                rtpServerParam.isSsrcCheck() ?
                        Long.parseLong(rtpServerParam.getSsrc()) : 0,
                rtpServerParam.getPort(),
                rtpServerParam.isOnlyAuto(),
                rtpServerParam.isDisableAudio(),
                rtpServerParam.isReUsePort(),
                rtpServerParam.getTcpMode());

        if (rtpServerPort == 0) {
            callback.run(InviteErrorCode.ERROR_FOR_RESOURCE_EXHAUSTION.getCode(), "开启RTPServer失败", null);
            // 释放ssrc
            if (rtpServerParam.getPresetSsrc() == null) {
                ssrcFactory.releaseSsrc(rtpServerParam.getMediaServer().getId(), rtpServerParam.getSsrc());
            }
            return null;
        }

        rtpServerParam.setPort(rtpServerPort);

        // 设置流超时的定时任务
        String timeOutTaskKey = UUID.randomUUID().toString();

        SSRCInfo ssrcInfo = new SSRCInfo(rtpServerPort, rtpServerParam.getSsrc(), rtpServerParam.getApp(), rtpServerParam.getStreamId(), timeOutTaskKey);
        OpenRTPServerResult openRTPServerResult = new OpenRTPServerResult();
        openRTPServerResult.setSsrcInfo(ssrcInfo);

        Hook rtpHook = Hook.getInstance(HookType.on_media_arrival, ssrcInfo.getApp(), rtpServerParam.getStreamId(), rtpServerParam.getMediaServer().getId());

        String pendingKey = pendingKey(rtpServerParam.getMediaServer().getId(), rtpServerParam.getStreamId());
        PendingOpen pending = new PendingOpen(rtpServerPort, rtpServerParam.getSsrc(), (code, msg) -> {
            // 收流端口已被外部关闭（设备BYE、ZLM收流超时等），不必再等待流到达
            dynamicTask.stop(timeOutTaskKey);
            subscribe.removeSubscribe(rtpHook);
            if (rtpServerParam.getPresetSsrc() == null) {
                ssrcFactory.releaseSsrc(rtpServerParam.getMediaServer().getId(), rtpServerParam.getSsrc());
            }
            callback.run(code, msg, openRTPServerResult);
        });
        pendingOpens.put(pendingKey, pending);

        dynamicTask.startDelay(timeOutTaskKey, () -> {
            if (!pendingOpens.remove(pendingKey, pending)) {
                return;
            }
            // 收流超时
            // 释放ssrc
            if (rtpServerParam.getPresetSsrc() == null) {
                ssrcFactory.releaseSsrc(rtpServerParam.getMediaServer().getId(), rtpServerParam.getSsrc());
            }
            // 关闭收流端口
            mediaServerService.closeRTPServer(rtpServerParam.getMediaServer(), rtpServerParam.getStreamId());
            subscribe.removeSubscribe(rtpHook);
            callback.run(InviteErrorCode.ERROR_FOR_STREAM_TIMEOUT.getCode(), InviteErrorCode.ERROR_FOR_STREAM_TIMEOUT.getMsg(), openRTPServerResult);
        }, userSetting.getPlayTimeout());

        // 开启流到来的监听
        subscribe.addSubscribe(rtpHook, (hookData) -> {
            if (!pendingOpens.remove(pendingKey, pending)) {
                return;
            }
            dynamicTask.stop(timeOutTaskKey);
            // hook响应
            openRTPServerResult.setHookData(hookData);
            callback.run(InviteErrorCode.SUCCESS.getCode(), InviteErrorCode.SUCCESS.getMsg(), openRTPServerResult);
            subscribe.removeSubscribe(rtpHook);
        });

        return ssrcInfo;
    }

    @Override
    public boolean cancelPending(String mediaServerId, String streamId, Integer port, String ssrc, int code, String msg) {
        if (mediaServerId == null || streamId == null) {
            return false;
        }
        String key = pendingKey(mediaServerId, streamId);
        PendingOpen pending = pendingOpens.get(key);
        if (pending == null) {
            return false;
        }
        // 同一流ID会被重复使用，端口/SSRC对不上说明是旧会话的迟到事件，不能误伤新请求
        if (port != null && port > 0 && port != pending.port) {
            log.info("[开启RTP收流] 忽略旧收流端口的事件，stream: {}, 事件端口: {}, 当前端口: {}", streamId, port, pending.port);
            return false;
        }
        if (ssrc != null && !ssrc.isEmpty() && pending.ssrc != null && !ssrc.equals(pending.ssrc)) {
            log.info("[开启RTP收流] 忽略旧会话的事件，stream: {}, 事件ssrc: {}, 当前ssrc: {}", streamId, ssrc, pending.ssrc);
            return false;
        }
        if (!pendingOpens.remove(key, pending)) {
            return false;
        }
        log.info("[开启RTP收流] 收流端口已关闭，结束等待，mediaServerId: {}, stream: {}, 原因: {}", mediaServerId, streamId, msg);
        try {
            pending.fail.accept(code, msg);
        } catch (Exception e) {
            log.error("[开启RTP收流] 结束等待时回调异常，stream: {}", streamId, e);
        }
        return true;
    }

    private static String pendingKey(String mediaServerId, String streamId) {
        return mediaServerId + ":" + streamId;
    }

    /**
     * 等待流到达的请求，同一时刻只会被成功、超时、取消三者之一处理
     */
    private static final class PendingOpen {
        private final int port;
        private final String ssrc;
        private final BiConsumer<Integer, String> fail;

        private PendingOpen(int port, String ssrc, BiConsumer<Integer, String> fail) {
            this.port = port;
            this.ssrc = ssrc;
            this.fail = fail;
        }
    }
}
