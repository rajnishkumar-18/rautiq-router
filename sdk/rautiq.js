// Copyright (c) 2026 Rajnish Kumar. All Rights Reserved.
(function (global) {
  const loadedScripts = {};
  let config = {
    apiBase: "http://127.0.0.1:8000",
    timeoutMs: 1500,
    mode: "sandbox",
    razorpayKeyId: "",
    onFailOpen: null,
  };

  function loadScript(src) {
    if (loadedScripts[src]) return loadedScripts[src];
    loadedScripts[src] = new Promise((resolve, reject) => {
      const s = document.createElement("script");
      s.src = src;
      s.async = true;
      s.onload = () => resolve(true);
      s.onerror = () => reject(new Error("Failed to load " + src));
      document.head.appendChild(s);
    });
    return loadedScripts[src];
  }

  async function requestRecovery({ orderId, failedGateway, amountInr, binPrefix, mcc, errInfo, attemptNumber }) {
    const res = await fetch(`${config.apiBase}/v1/recover-pay`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        order_id: orderId,
        failed_gateway: failedGateway,
        amount_inr: amountInr,
        bin_prefix: binPrefix,
        mcc,
        error_code: errInfo?.code || "",
        error_reason: errInfo?.reason || "",
        error_source: errInfo?.source || "",
        error_description: errInfo?.description || errInfo?.message || "",
        attempt_number: attemptNumber,
      }),
    });
    if (!res.ok) throw new Error(`RECOVERY_HTTP_${res.status}`);
    return res.json();
  }

  async function createDropoffLink({ orderId, amountInr, binPrefix, mcc, failedGateways }) {
    try {
      const res = await fetch(`${config.apiBase}/v1/recovery-link`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          order_id: orderId,
          amount_inr: amountInr,
          bin_prefix: binPrefix,
          mcc,
          failed_gateways: failedGateways,
        }),
      });
      if (!res.ok) return null;
      return res.json();
    } catch (_) {
      return null;
    }
  }

  async function launchGatewayCheckout(data, opts, state) {
    const { amountInr, binPrefix, mcc, merchantName, onRouted, onSuccess, onFailure, onRecovering, onDropoff } = opts;
    let completed = false;
    let recoveringNow = false;

    const triggerSilentFailover = async (failedGateway, errInfo) => {
      if (state.recoveryAttempted) {
        onFailure?.({ ...data, error: errInfo, recoveryExhausted: true });
        return;
      }
      state.recoveryAttempted = true;
      recoveringNow = true;
      try {
        const rec = await requestRecovery({
          orderId: data.order_id,
          failedGateway,
          amountInr,
          binPrefix,
          mcc,
          errInfo,
          attemptNumber: 1,
        });

        if (rec.status === "RECOVERING") {
          console.info(`[Rautiq Smart Recovery] Switching ${failedGateway} -> ${rec.gateway}`, rec);
          onRecovering?.(rec);
          onRouted?.(rec);
          await launchGatewayCheckout(rec, opts, state);
          return;
        }
        onFailure?.(rec);
      } catch (recErr) {
        onFailure?.({ ...data, error: errInfo, recoveryError: recErr.message });
      }
    };

    // 1. Razorpay Standard Checkout
    if (data.gateway === "razorpay") {
      await loadScript("https://checkout.razorpay.com/v1/checkout.js");
      const rzp = new global.Razorpay({
        key: config.razorpayKeyId,
        amount: Math.round(amountInr * 100),
        currency: "INR",
        name: merchantName,
        order_id: data.gateway_order_id,
        handler: (resp) => {
          completed = true;
          onSuccess?.({ ...data, gatewayResponse: resp });
        },
        modal: {
          ondismiss: async () => {
            if (!completed && !recoveringNow) {
              const link = await createDropoffLink({
                orderId: data.order_id,
                amountInr,
                binPrefix,
                mcc,
                failedGateways: [],
              });
              if (link) {
                console.info("[Rautiq Drop-off Recovery Link]", link.recovery_url);
                onDropoff?.(link);
              }
            }
          },
        },
      });

      rzp.on("payment.failed", async (failResp) => {
        try { rzp.close(); } catch (_) {}
        await triggerSilentFailover("razorpay", failResp?.error || {});
      });

      rzp.open();
      return data;
    }

    // 2. Cashfree Hosted Web Checkout (v3 Modal)
    if (data.gateway === "cashfree") {
      await loadScript("https://sdk.cashfree.com/js/v3/cashfree.js");
      const cashfree = global.Cashfree({ mode: config.mode });
      const result = await cashfree.checkout({
        paymentSessionId: data.payment_session_id,
        redirectTarget: "_modal",
      });
      if (result?.error) {
        const msg = (result.error.message || "").toLowerCase();
        if (msg.includes("closed") || msg.includes("cancel") || msg.includes("abort") || msg.includes("dismiss")) {
          const link = await createDropoffLink({
            orderId: data.order_id,
            amountInr,
            binPrefix,
            mcc,
            failedGateways: [],
          });
          if (link) {
            console.info("[Rautiq Drop-off Recovery Link]", link.recovery_url);
            onDropoff?.(link);
          }
          onFailure?.({ ...data, error: result.error, recoveryLink: link });
        } else {
          await triggerSilentFailover("cashfree", {
            code: result.error.code || "GATEWAY_ERROR",
            reason: "payment_failed",
            source: "gateway",
            description: result.error.message || "",
          });
        }
      } else {
        completed = true;
        onSuccess?.({ ...data, gatewayResponse: result });
      }
      return data;
    }

    throw new Error("UNSUPPORTED_GATEWAY");
  }

  const Rautiq = {
    init(userConfig) {
      config = { ...config, ...userConfig };
    },

    async pay({
      amountInr,
      binPrefix = "411111",
      mcc = "5411",
      merchantName = "Rautiq Store",
      onRouted,
      onSuccess,
      onFailure,
      onRecovering,
      onDropoff,
    }) {
      const idempotencyKey = "rq_" + Date.now() + "_" + Math.random().toString(36).slice(2, 8);
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), config.timeoutMs);

      try {
        const res = await fetch(`${config.apiBase}/v1/live-pay`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            amount_inr: amountInr,
            idempotency_key: idempotencyKey,
            bin_prefix: binPrefix,
            mcc,
          }),
          signal: controller.signal,
        });
        clearTimeout(timer);

        if (!res.ok) throw new Error(`RAUTIQ_HTTP_${res.status}`);
        const data = await res.json();

        if (data.status === "HARD_DECLINED") {
          onFailure?.(data);
          return data;
        }
        if (data.status !== "PROCESSING") {
          throw new Error(`RAUTIQ_STATUS_${data.status}`);
        }

        onRouted?.(data);
        return await launchGatewayCheckout(
          data,
          { amountInr, binPrefix, mcc, merchantName, onRouted, onSuccess, onFailure, onRecovering, onDropoff },
          { recoveryAttempted: false }
        );
      } catch (err) {
        clearTimeout(timer);
        const reason = err.name === "AbortError" ? `RAUTIQ_TIMEOUT_${config.timeoutMs}MS` : err.message;
        if (typeof config.onFailOpen === "function") {
          return config.onFailOpen({ reason, amountInr, idempotencyKey });
        }
        onFailure?.({ status: "FAIL_OPEN_UNHANDLED", reason });
      }
    },
  };

  global.Rautiq = Rautiq;
})(window);

