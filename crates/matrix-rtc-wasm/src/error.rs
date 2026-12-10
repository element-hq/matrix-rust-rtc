// Copyright 2026 Element Creations Ltd.
//
// SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-Element-Commercial
// Please see LICENSE in the repository root for full details.

//! Typed rejections: what the FFI's `MatrixRtcFfiError` variants say, as a JS
//! `Error` named `RtcError` with a `code` and the variant's fields, so a page
//! tells a timed-out join from a refused one without reading the message.

use js_sys::{Error, Reflect};
use matrix_rtc_call::RtcError;
use matrix_rtc_call_sdk::AttachError;
use matrix_rtc_core::JoinError;
use wasm_bindgen::JsValue;

/// `RtcError` in `ts_types`: `message` is the error's text, `code` its kind,
/// and the fields of that kind beside them.
fn typed(message: &str, code: &str, fields: &[(&str, JsValue)]) -> JsValue {
    let error = Error::new(message);
    error.set_name("RtcError");
    let set = |key: &str, value: &JsValue| {
        let _ = Reflect::set(&error, &JsValue::from_str(key), value);
    };
    set("code", &JsValue::from_str(code));
    for (key, value) in fields {
        set(key, value);
    }
    error.into()
}

fn optional(value: Option<String>) -> JsValue {
    value.map_or(JsValue::NULL, |value| JsValue::from_str(&value))
}

/// A failed `room()`, `joinCall()` or `leave()`.
pub(crate) fn rtc_error(error: RtcError) -> JsValue {
    let message = error.to_string();
    match error {
        RtcError::RoomAlreadyOpen(_) => typed(&message, "room_already_open", &[]),
        RtcError::Backend(_) => typed(&message, "backend", &[]),
        RtcError::Reaction(_) => typed(&message, "reaction", &[]),
        RtcError::SessionOver => typed(&message, "call_over", &[]),
        RtcError::Join(JoinError::SlotClosed { slot_id }) => typed(
            &message,
            "slot_closed",
            &[("slot_id", JsValue::from_str(&slot_id))],
        ),
        RtcError::Join(JoinError::TimedOut) => typed(&message, "join_timed_out", &[]),
        RtcError::Join(JoinError::Refused {
            errcode,
            message: reason,
        }) => typed(
            &message,
            "join_refused",
            &[
                ("errcode", optional(errcode)),
                ("reason", JsValue::from_str(&reason)),
            ],
        ),
        RtcError::Join(JoinError::NoLiveKitTransport { transport_type }) => typed(
            &message,
            "no_livekit_transport",
            &[("transport_type", JsValue::from_str(&transport_type))],
        ),
        RtcError::Join(JoinError::TokenEndpointUnsupported) => {
            typed(&message, "token_endpoint_unsupported", &[])
        }
        _ => typed(&message, "invalid_input", &[]),
    }
}

/// A failed `connectMedia()`.
pub(crate) fn attach_error(error: AttachError) -> JsValue {
    let message = error.to_string();
    let code = match error {
        AttachError::NotJoined(_) => "not_joined",
        AttachError::UnsupportedTransport(_) => "unsupported_transport",
        AttachError::Transport(_) => "transport",
    };
    typed(&message, code, &[])
}
