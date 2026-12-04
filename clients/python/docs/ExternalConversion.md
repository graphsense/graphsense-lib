# ExternalConversion

External conversion (DEX swap or bridge) model.

## Properties

Name | Type | Description | Notes
------------ | ------------- | ------------- | -------------
**conversion_type** | **str** |  | 
**from_address** | **str** |  | 
**to_address** | **str** |  | 
**from_asset** | **str** |  | 
**to_asset** | **str** |  | 
**from_amount** | **str** |  | 
**to_amount** | **str** |  | 
**from_asset_transfer** | **str** |  | 
**to_asset_transfer** | **str** |  | 
**from_network** | **str** |  | 
**to_network** | **str** |  | 
**from_is_supported_asset** | **bool** |  | 
**to_is_supported_asset** | **bool** |  | 
**protocol** | **str** | Bridge rows: the protocol the bridge went through (across, cctp, debridge, layerzero, wormhole, relay). New values may be added. | [optional] 
**protocol_app** | **str** | Bridge rows: the app on top of the protocol, where known (LayerZero: stargate, usdt0). New values may be added. | [optional] 
**transfer_id** | **str** | Bridge rows: the protocol&#39;s own id of the transfer, where known (Across: the deposit id; deBridge: the order id; LayerZero: the message guid; Wormhole: the VAA id; CCTP: Circle&#39;s nonce; Relay: the order id). | [optional] 
**partial_reason** | **str** | Bridge rows: set when the row is not final, because a lookup on the other chain failed (counter_lookup_failed) or ran out of time (counter_lookup_timeout). Ask again later. | [optional] 
**from_route** | **List[str]** | Bridge rows: the ids (&lt;tx_hash&gt;_T&lt;n&gt;, as in from_asset_transfer) of the source tx&#39;s token transfers that carried the bridged asset through router or executor contracts to the source leg&#39;s payer, in flow order, back as far as each payer had one funder that passed on what it got. The first transfer&#39;s sender is the user only when the route reaches the tx&#39;s sender; most routes stop earlier, at a contract or another account. Absent when not known or empty. | [optional] 
**to_route** | **List[str]** | Bridge rows: the ids (&lt;tx_hash&gt;_T&lt;n&gt;, as in to_asset_transfer) of the destination tx&#39;s token transfers that carry the paid asset onward from the destination leg&#39;s payee, in flow order. Absent when not known or empty. | [optional] 

## Example

```python
from graphsense.models.external_conversion import ExternalConversion

# TODO update the JSON string below
json = "{}"
# create an instance of ExternalConversion from a JSON string
external_conversion_instance = ExternalConversion.from_json(json)
# print the JSON string representation of the object
print(ExternalConversion.to_json())

# convert the object into a dict
external_conversion_dict = external_conversion_instance.to_dict()
# create an instance of ExternalConversion from a dict
external_conversion_from_dict = ExternalConversion.from_dict(external_conversion_dict)
```
[[Back to Model list]](../README.md#documentation-for-models) [[Back to API list]](../README.md#documentation-for-api-endpoints) [[Back to README]](../README.md)


