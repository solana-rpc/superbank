// SPDX-License-Identifier: AGPL-3.0-only
use jsonrpc_core::Error;
use serde::Deserialize;
use serde_json::Value;
use solana_message::Address;

#[derive(Default, Deserialize)]
struct Config {
    percentile: Option<u16>,
}

fn parse(params: Option<Vec<Value>>) -> Result<(Vec<Address>, u16), Error> {
    let mut params = params.unwrap_or_default().into_iter();
    if params.len() > 2 {
        return Err(Error::invalid_params_with_details(
            "Expected from 0 to 2 parameters.",
            format!("Got: {}", params.len()),
        ));
    }
    let keys: Option<Vec<String>> = decode(params.next())?;
    let config: Option<Config> = decode(params.next())?;
    let keys = keys.unwrap_or_default();
    if keys.len() > 128 {
        return Err(Error::invalid_params("Too many inputs provided; max 128"));
    }
    let keys = keys
        .into_iter()
        .map(|key| {
            key.parse()
                .map_err(|e| Error::invalid_params(format!("Invalid param: {e:?}")))
        })
        .collect::<Result<_, _>>()?;
    let p = config.unwrap_or_default().percentile.unwrap_or(0);
    if p > 10000 {
        return Err(Error::invalid_params(
            "Percentile is too big; max value is 10000",
        ));
    }
    Ok((keys, p))
}

fn decode<T: serde::de::DeserializeOwned>(value: Option<Value>) -> Result<Option<T>, Error> {
    serde_json::from_value(value.unwrap_or(Value::Null))
        .map_err(|e| Error::invalid_params(format!("Invalid params: {e}.")))
}

pub(super) fn handle(
    state: &crate::state::AppState,
    id: Value,
    params: Option<Vec<Value>>,
) -> axum::response::Response {
    let mut route = super::RouteMetric::for_state("getRecentPrioritizationFees", state);
    let (keys, percentile) = match parse(params) {
        Ok(parsed) => parsed,
        Err(error) => {
            route.invalid_params();
            return crate::rpc::json_rpc_error_response(id, -32602, error.message, error.data);
        }
    };
    let samples = state.head_cache.as_ref().and_then(|head| {
        route.source_head_cache();
        head.recent_fees(&keys, percentile)
    });
    match samples {
        Some(rows) => {
            route.success();
            crate::rpc::json_rpc_success_response(id, rows)
        }
        None => {
            route.rpc_error();
            crate::rpc::responses::json_rpc_unhealthy_response(
                id,
                "Recent prioritization fee data unavailable",
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn optional_inputs_and_percentile_bounds() {
        assert_eq!(parse(None).unwrap(), (vec![], 0));
        for args in [vec![], vec![json!([])], vec![Value::Null, json!({})]] {
            assert_eq!(parse(Some(args)).unwrap(), (vec![], 0));
        }
        for p in [0, 5000, 9999, 10000] {
            assert_eq!(
                parse(Some(vec![json!([]), json!({"percentile":p})]))
                    .unwrap()
                    .1,
                p
            );
        }
        for invalid in [json!(10001), json!(-1), json!(0.1), json!("5000")] {
            assert!(parse(Some(vec![json!([]), json!({"percentile":invalid})])).is_err());
        }
    }

    #[test]
    fn rejects_malformed_and_counts_keys_before_deduplication() {
        let key = Address::from([8; 32]).to_string();
        assert_eq!(
            parse(Some(vec![json!(vec![&key; 128])])).unwrap().0.len(),
            128
        );
        assert_eq!(
            parse(Some(vec![json!(vec![&key; 129])]))
                .unwrap_err()
                .message,
            "Too many inputs provided; max 128"
        );
        for args in [
            vec![json!({})],
            vec![json!(["?"])],
            vec![json!([42])],
            vec![json!([]), json!(42)],
            vec![Value::Null; 3],
        ] {
            assert_eq!(
                parse(Some(args)).unwrap_err().code,
                jsonrpc_core::ErrorCode::InvalidParams
            );
        }
    }
}
