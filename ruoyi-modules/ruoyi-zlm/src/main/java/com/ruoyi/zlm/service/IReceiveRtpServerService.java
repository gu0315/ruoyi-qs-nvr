package com.ruoyi.zlm.service;

import com.ruoyi.zlm.api.domain.RTPServerParam;
import com.ruoyi.zlm.domain.OpenRTPServerResult;
import com.ruoyi.zlm.domain.SSRCInfo;

/**
 * @FileName IReceiveRtpServerService
 * @Description
 * @Author fengcheng
 * @date 2026-04-07
 **/
public interface IReceiveRtpServerService {

    SSRCInfo openRTPServer(RTPServerParam rtpServerParam, ErrorCallback<OpenRTPServerResult> callback);

    /**
     * 收流端口被关闭（设备BYE、ZLM收流超时等）时，立即结束仍在等待流到达的请求
     *
     * @param mediaServerId 媒体服务器ID
     * @param streamId      流ID
     * @param port          触发事件的收流端口，为空时不校验
     * @param ssrc          触发事件的会话SSRC，为空时不校验
     * @param code          错误码
     * @param msg           错误信息
     * @return 是否存在并结束了等待中的请求
     */
    boolean cancelPending(String mediaServerId, String streamId, Integer port, String ssrc, int code, String msg);
}
