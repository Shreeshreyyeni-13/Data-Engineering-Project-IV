## Data Quality and Validation Rules

### 1. Data Quality Checks

The following checks are performed to maintain data accuracy, consistency and reliability:

1. **Missing Values:** Identify NULL and empty values in mandatory columns.
2. **Duplicate Records:** Identify duplicate Plan IDs, Subscriber IDs, Usage IDs and Ticket IDs.
3. **Data Type Validation:** Convert date, numeric and integer columns into appropriate data types.
4. **Standardization:** Remove unwanted spaces and standardize text using uppercase and title case.
5. **Date Validation:** Identify invalid dates and future dates.
6. **Range Validation:** Ensure usage, billing and count values are not negative.
7. **Consistency Checks:** Verify relationships between subscriber status, churn dates and ticket status.
8. **Referential Integrity:** Validate Plan IDs and Subscriber IDs across related datasets.

### 2. Table-wise Validation Rules

**Plans**
- Plan ID and Plan Name must not be empty.
- Plan Type must be PREPAID or POSTPAID.
- Monthly Fee and Data Limit must be greater than zero.
- Voice Limit and Contract Months must not be negative.
- Plan ID must be unique.

**Subscribers**
- Subscriber ID, Subscriber Name, Region and Plan ID must not be empty.
- Gender must be MALE, FEMALE or OTHER.
- Subscriber Status must be ACTIVE or CHURNED.
- Activation Date must be valid and not in the future.
- CHURNED subscribers must have a valid Churn Date.
- ACTIVE subscribers must have an empty Churn Date.
- Churn Date must be on or after Activation Date.
- Subscriber ID must be unique.

**Usage**
- Usage ID and Subscriber ID must not be empty.
- Usage Month must be a valid date.
- Data Used, Voice Minutes, SMS Count and Dropped Calls must not be negative.
- Bill Amount must not be negative.
- Usage ID must be unique.

**Tickets**
- Ticket ID and Subscriber ID must not be empty.
- Created Date must be valid and not in the future.
- Category must be BILLING, NETWORK, DEVICE, PLAN_CHANGE or OTHER.
- Priority must be LOW, MEDIUM or HIGH.
- Ticket Status must be OPEN, RESOLVED or ESCALATED.
- RESOLVED tickets must have a valid Resolution Hours value.
- OPEN and ESCALATED tickets must have an empty Resolution Hours value.
- Ticket ID must be unique.

### 3. Data Validation and Rejection

- Valid records are stored in Silver Valid Tables.
- Invalid records are moved to Silver Rejected Tables.
- Rejection reasons are captured in the validation_reason column.
- Rejected timestamps are added for tracking.
- Multiple validation failures are recorded for each rejected record.

### 4. Data Reconciliation

Bronze Records = Silver Valid Records + Silver Rejected Records

This ensures that all ingested records are accounted for and maintains data quality throughout the pipeline.
