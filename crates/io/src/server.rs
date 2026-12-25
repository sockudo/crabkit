//! `rpc.IOInfo` / `rpc.IOInfoSIP` psrpc servers.

use std::rc::Rc;

use crabkit_proto::{Message, rpc};
use crabkit_psrpc::{Bus, Code, Error, Method};

use crate::IoRef;

fn method(service: &'static str, name: &'static str) -> Method {
    // every IOInfo method is a claimed queue RPC without topic
    Method { service, method: name, topic: Vec::new(), queue: true, require_claim: true }
}

macro_rules! handler {
    ($io:expr, $req:ty, |$i:ident, $r:ident| $body:expr) => {{
        let io: IoRef = $io.clone();
        let h: crabkit_psrpc::Handler = Rc::new(move |inc: crabkit_psrpc::Incoming| {
            let $i = io.clone();
            Box::pin(async move {
                let $r = <$req>::decode(inc.request).map_err(|e| Error::new(Code::MalformedRequest, e.to_string()))?;
                let res = $body.await?;
                Ok(Message::encode_to_vec(&res))
            })
        });
        h
    }};
}

/// Serve IOInfo (and IOInfoSIP) on `bus`.
pub async fn register(bus: &Bus, io: &IoRef) -> Result<(), Error> {
    let empty = |r: Result<(), Error>| r;
    for svc in ["IOInfo"] {
        bus.register(method(svc, "CreateEgress"), None, handler!(io, crabkit_proto::EgressInfo, |io, r| async move {
            empty(io.io_create_egress(r).await)
        }))
        .await?;
        bus.register(method(svc, "UpdateEgress"), None, handler!(io, crabkit_proto::EgressInfo, |io, r| async move {
            empty(io.io_update_egress(r).await)
        }))
        .await?;
        bus.register(method(svc, "GetEgress"), None, handler!(io, rpc::GetEgressRequest, |io, r| async move {
            io.load_egress(&r.egress_id).await
        }))
        .await?;
        bus.register(method(svc, "ListEgress"), None, handler!(io, crabkit_proto::ListEgressRequest, |io, r| async move {
            io.io_list_egress(r).await
        }))
        .await?;
        bus.register(method(svc, "UpdateMetrics"), None, handler!(io, rpc::UpdateMetricsRequest, |_io, r| async move {
            let id = r.info.as_ref().map(|i| i.egress_id.as_str()).unwrap_or_default();
            tracing::info!(egress = id, avg_cpu = r.avg_cpu_usage, max_cpu = r.max_cpu_usage, "received egress metrics");
            Ok::<(), Error>(())
        }))
        .await?;
        bus.register(method(svc, "CreateIngress"), None, handler!(io, crabkit_proto::IngressInfo, |io, r| async move {
            io.io_create_ingress(r).await
        }))
        .await?;
        bus.register(method(svc, "GetIngressInfo"), None, handler!(io, rpc::GetIngressInfoRequest, |io, r| async move {
            io.io_get_ingress_info(r).await
        }))
        .await?;
        bus.register(method(svc, "UpdateIngressState"), None, handler!(io, rpc::UpdateIngressStateRequest, |io, r| async move {
            empty(io.io_update_ingress_state(r).await)
        }))
        .await?;
    }
    for svc in ["IOInfo", "IOInfoSIP"] {
        bus.register(
            method(svc, "GetSIPTrunkAuthentication"),
            None,
            handler!(io, rpc::GetSipTrunkAuthenticationRequest, |io, r| async move { io.io_sip_trunk_auth(r).await }),
        )
        .await?;
        bus.register(
            method(svc, "EvaluateSIPDispatchRules"),
            None,
            handler!(io, rpc::EvaluateSipDispatchRulesRequest, |io, r| async move { io.io_evaluate_sip_dispatch(r).await }),
        )
        .await?;
        bus.register(method(svc, "UpdateSIPCallState"), None, handler!(io, rpc::UpdateSipCallStateRequest, |_io, _r| async move {
            Ok::<(), Error>(())
        }))
        .await?;
        bus.register(method(svc, "RecordCallContext"), None, handler!(io, rpc::RecordCallContextRequest, |_io, _r| async move {
            Ok::<(), Error>(())
        }))
        .await?;
    }
    Ok(())
}

/// Periodic housekeeping (ended egress sweep); run on one shard.
pub async fn housekeeping(io: IoRef) {
    loop {
        tokio::time::sleep(crate::egress::SWEEP_INTERVAL).await;
        if let Err(e) = io.clean_ended_egress().await {
            tracing::warn!("could not clean egress info: {e}");
        }
    }
}
