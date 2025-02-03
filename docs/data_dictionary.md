# Sample data dictionary

## policies.csv
| Column | Type | Notes |
|---|---|---|
| policy_id | string | Mixed case IDs |
| customer_id | string | Member reference |
| policy_type | string | auto/home/life/health (messy casing) |
| state | string | US state code (dirty values present) |
| effective_date / expiration_date | string | Multiple date formats |
| premium_amount | string | May contain `N/A` |
| ssn / email | string | PII — masked in curated zone |
| updated_at | string | Mid-year policy updates |

## claims_api.json
| Column | Type | Notes |
|---|---|---|
| claim_id | string | Business key |
| policy_id | string | May be orphan / wrong case |
| claim_type | string | collision/theft/fire/water/medical |
| loss_date / reported_date | string | Mixed formats; late reports included |
| claim_amount | number/null | Negatives and nulls exist |
| status | string | Dirty enums |
| member_phone | string | PII — masked |

## claim_payments.csv
| Column | Type | Notes |
|---|---|---|
| payment_id | string | Payment event id |
| claim_id | string | FK to claims |
| payment_date | date string | |
| paid_amount | number | |
| payment_method | string | ACH/CHECK/WIRE (messy) |
