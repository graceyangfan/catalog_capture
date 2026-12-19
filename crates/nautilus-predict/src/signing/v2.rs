//! Predict protocol EIP-712 domain and order hashing (official SDK 1.8.8 / Python 0.1.8).
use crate::{common::environment::PredictEnvironment, http::v2::PredictV2Order};
use alloy::{
    primitives::{Address, B256, U256, address},
    sol,
    sol_types::{SolStruct, eip712_domain},
};

sol! {
    struct Order {
        uint256 salt;
        address maker;
        uint256 positionId;
        uint256 makerAmount;
        uint256 takerAmount;
        uint8 side;
        uint256 expiration;
        bytes32 builder;
    }
}

/// One Exchange serves every market on a given Predict protocol deployment.
pub const fn exchange_contract(environment: PredictEnvironment) -> Address {
    match environment {
        PredictEnvironment::BnbMainnet => address!("00000000009b45227835cf7dFfe6385d4EE937CC"),
        PredictEnvironment::BnbTestnet => address!("888888aE7C528E2Cff3118c9035AF526829Ddb5D"),
    }
}

fn typed_order(order: &PredictV2Order) -> Order {
    Order {
        salt: order.salt,
        maker: order.maker,
        positionId: order.position_id,
        makerAmount: order.maker_amount,
        takerAmount: order.taker_amount,
        side: order.side.into(),
        expiration: U256::from(order.expiration),
        builder: order.builder,
    }
}

/// Public hash before any Predict Account ERC-1271 signature wrapping.
pub fn order_hash(order: &PredictV2Order, environment: PredictEnvironment) -> B256 {
    let domain = eip712_domain! {
        name: "predict.fun Exchange",
        version: "1",
        chain_id: environment.chain_id(),
        verifying_contract: exchange_contract(environment),
    };
    typed_order(order).eip712_signing_hash(&domain)
}
