# AdventureWorks Cycles – Power BI Project

## 1. Project overview

This archive contains a Power BI report (`Practise.pbix`), the raw AdventureWorks sales and reference data used for analysis, and three Excel workbooks containing separate data-cleaning and transformation exercises.

The Power BI report is focused on sales performance, revenue, orders, products, customers, territories, and returns. The report also contains pages for product-level analysis, natural-language exploration, Key Influencers, a Decomposition Tree, and supporting measure/model checks.

> **Important:** The Excel practice workbooks and the small text/reference files are separate learning resources in this archive. Their presence does not, by itself, mean that they are connected to the AdventureWorks Power BI data model.

## 2. Main Power BI file

| File | Description |
|---|---|
| `Practise.pbix` | Power BI Desktop report file. It contains the report pages, visuals, model data, and report configuration. |

### Report pages

The following page names were found in the report layout:

| Page | What it contains |
|---|---|
| `Top Line Report` | Executive-level sales overview. The page includes revenue trend and growth, category-wise revenue, customer revenue ranking, geographic revenue, product return information, target gauges, and date/continent slicers. |
| `Product Detail` | Product-level analysis with time-based charts, KPI visuals, and a product slicer. The referenced measures/fields include adjusted revenue, price adjustment, return rate, order quantity, and revenue/quantity targets. |
| `NLQ` | Natural-language query exploration supported by charts and tables. The page references revenue and order quantity alongside customer, territory, and product-subcategory fields. |
| `Key Influencer 1` | Key Influencers visual using sales, product, and territory fields, including order quantity, product price, and country. |
| `Key Influencer 2` | Key Influencers visual using product and product-subcategory fields, including product price and total revenue. |
| `Decomposition Tree` | Revenue breakdown using product category, product subcategory, and product. |
| `Function based visual title` | Revenue by category with a selected-year field/slicer. |
| `Tool Tip` | Tooltip page containing a category-wise view of total return quantity. |
| `Page 1` | Supporting model-check page. It contains tables comparing sales order quantity and return quantity by territory-related keys, along with notes about the territory keys in the territory, sales, and returns tables. |
| `Page 2` | Supporting measure-check page with cards and tables for a range of measures, including revenue, orders, products, returns, and time-intelligence calculations. |
| `Page 3` | Supporting time-intelligence check comparing total revenue with previous-month revenue measures. |

### Measures and analytical topics referenced in the report

The report layout references measures or fields covering:

- Revenue, total cost, profit/loss, and adjusted revenue.
- Total orders, order quantity, product count, and high-value orders.
- Return quantity and return rate.
- Year-over-year revenue growth.
- Month-to-date (MTD), quarter-to-date (QTD), and year-to-date (YTD) revenue.
- Previous-month revenue and prior-year bike sales.
- Revenue and order-quantity targets.
- Customer, country, territory, product, category, and subcategory analysis.

The report also references a `Price Adjustment` table/field and an `All Measure` measure table. Exact DAX formulas and relationship cardinalities have not been reproduced in this README.

## 3. Raw AdventureWorks CSV files

The ten CSV files form the core sales dataset and its supporting dimensions/reference tables. Row counts below exclude the header row.

| File | Data rows | Columns | Purpose / key fields |
|---|---:|---:|---|
| `AdventureWorks-Sales2015.csv` | 2,630 | 8 | 2015 sales transaction lines. Includes order date, stock date, order number, product, customer, territory, line item, and order quantity. |
| `AdventureWorks-Sales2016.csv` | 23,935 | 8 | 2016 sales transaction lines with the same structure as the 2015 sales file. |
| `AdventureWorks-Sales2017.csv` | 29,481 | 8 | 2017 sales transaction lines with the same structure as the other annual sales files; the supplied records cover January–June 2017. |
| `AdventureWorks-Returns.csv` | 1,809 | 4 | Product return records. Includes return date, territory key, product key, and return quantity. |
| `AdventureWorks-Customers.csv` | 18,148 | 13 | Customer attributes, including customer key, name, prefix, birth date, marital status, gender, email, annual income, children, education, occupation, and home ownership. |
| `AdventureWorks-Products.csv` | 293 | 11 | Product master data. Includes product key, subcategory key, SKU, product/model names, description, color, size, style, cost, and price. |
| `AdventureWorks-ProductSubcategories.csv` | 37 | 3 | Product subcategory lookup. Includes subcategory key/name and product category key. |
| `AdventureWorks-ProductCategories.csv` | 4 | 2 | Product category lookup. Includes category key and category name. |
| `AdventureWorks-Territories.csv` | 10 | 4 | Sales territory lookup. Includes sales territory key, region, country, and continent. |
| `AdventureWorks-Calendar.csv` | 912 | 1 | Calendar/date dimension, with a single `Date` column. The supplied calendar covers 1 January 2015 to 30 June 2017. |

### CSV column details

**Sales files** (`AdventureWorks-Sales2015.csv`, `AdventureWorks-Sales2016.csv`, `AdventureWorks-Sales2017.csv`)

- `OrderDate` – date on which the order was placed.
- `StockDate` – stock-related date in the source data.
- `OrderNumber` – sales order identifier.
- `ProductKey` – product reference.
- `CustomerKey` – customer reference.
- `TerritoryKey` – sales territory reference.
- `OrderLineItem` – line number within an order.
- `OrderQuantity` – quantity on the transaction line.

**Returns file** (`AdventureWorks-Returns.csv`)

- `ReturnDate`, `TerritoryKey`, `ProductKey`, `ReturnQuantity`.

**Customers file** (`AdventureWorks-Customers.csv`)

- `CustomerKey`, `Prefix`, `FirstName`, `LastName`, `BirthDate`, `MaritalStatus`, `Gender`, `EmailAddress`, `AnnualIncome`, `TotalChildren`, `EducationLevel`, `Occupation`, `HomeOwner`.

**Products file** (`AdventureWorks-Products.csv`)

- `ProductKey`, `ProductSubcategoryKey`, `ProductSKU`, `ProductName`, `ModelName`, `ProductDescription`, `ProductColor`, `ProductSize`, `ProductStyle`, `ProductCost`, `ProductPrice`.

**Product subcategories file** (`AdventureWorks-ProductSubcategories.csv`)

- `ProductSubcategoryKey`, `SubcategoryName`, `ProductCategoryKey`.

**Product categories file** (`AdventureWorks-ProductCategories.csv`)

- `ProductCategoryKey`, `CategoryName`.

**Territories file** (`AdventureWorks-Territories.csv`)

- `SalesTerritoryKey`, `Region`, `Country`, `Continent`.

**Calendar file** (`AdventureWorks-Calendar.csv`)

- `Date`.

### Suggested logical join keys

The column names indicate the following likely relationships between the raw files. Verify the actual relationships and filter directions in Power BI Model view before changing the model:

| From | To | Matching key |
|---|---|---|
| Sales files | Products | `ProductKey` |
| Sales files | Customers | `CustomerKey` |
| Sales files | Territories | `TerritoryKey` to `SalesTerritoryKey` |
| Returns | Products | `ProductKey` |
| Returns | Territories | `TerritoryKey` to `SalesTerritoryKey` |
| Products | Product subcategories | `ProductSubcategoryKey` |
| Product subcategories | Product categories | `ProductCategoryKey` |
| Sales / Returns | Calendar | `OrderDate` / `ReturnDate` to `Date`, respectively |

The sales files are split by year. For combined reporting, they can be appended into one sales fact table, provided the data types and column structures remain consistent.

## 4. Excel practice workbooks

These workbooks contain additional Power Query / Excel data-preparation exercises and sample data.

### `Fill.xlsx`

Contains two worksheets:

- `Fill Down` – sample tabular data with blank category values, useful for practising Fill Down.
- `Fill Up` – similar sample data for practising Fill Up.

### `Column-from-Example.xlsx`

Contains six worksheets:

- `Split Name1` – account/customer sample data with names in a combined field.
- `Split Name2` – sample data showing names without the same spacing pattern.
- `Join Name` – first, middle, and last name columns for combining text fields.
- `Clean Data` – sample unstructured text entries for cleaning/extraction practice.
- `Split` – sample codes for splitting/extracting parts of text.
- `Date` – a list of order dates for date transformation practice.

### `Unpivot-Data.xlsx`

Contains three worksheets:

- `Survey Data` – wide-format employee survey data. It includes respondent attributes (such as region, position, domain, and tenure) and multiple survey-question columns.
- `Theory` – a small sample showing selected respondents and survey responses.
- `Hide` – long-format data with respondent attributes plus `Attribute` and `Value` columns, demonstrating an unpivoted structure.

## 5. Text and reference files

| File | Contents |
|---|---|
| `JSON Column.txt.txt` | Small tabular example with `Key`, `IDNumber`, `Module`, and `JsonResult` fields. The `JsonResult` values contain JSON-formatted examples for flight and accommodation/stay details. The filename has a repeated `.txt` extension. |
| `NW.txt.txt` | Contains the Northwind OData service endpoint: `https://services.odata.org/Northwind/Northwind.svc/`. The filename has a repeated `.txt` extension. |
| `PubNub.txt` | Contains PubNub dataset connection notes: dataset name, channel name, and a subscription key. The key is intentionally not repeated in this README; protect it as a connection credential. |
| `debug.log` | Windows/Chromium-style log entries reporting a `directory_reader_win` path-not-found error. This appears to be an environment/debug log rather than a business dataset. |

## 6. How to open and work with the project

1. Extract the ZIP archive to a local folder, keeping the CSV files together.
2. Install/open Power BI Desktop.
3. Open `Practise.pbix` in Power BI Desktop.
4. Explore the report pages listed in Section 2. Use the slicers and interactive visuals to filter the report.
5. To inspect or modify the data model, open **Model view**. Review table relationships and key fields before editing them.
6. To inspect or refresh source data, open **Transform data** and review **Data source settings**. If the PBIX points to a different computer or folder, update the source paths to the extracted CSV locations and then refresh.
7. Use the Excel workbooks separately to practise Fill Up/Down, split/merge, date handling, data cleaning, and unpivot transformations.

The PBIX file contains an embedded data model. The original source paths and refresh configuration may still depend on the computer/environment in which the report was authored; update them when necessary.

## 7. Data handling notes

- The customer CSV contains personal-data-style fields such as names, email addresses, birth dates, income, and demographic attributes. Treat it as sample/training data and avoid publishing it unnecessarily.
- The PubNub notes file contains a subscription key. Do not commit or share that key publicly; rotate it if it has been exposed unintentionally.
- Check date and numeric data types after import. Some CSV files may be interpreted differently depending on locale settings.
- The calendar file uses more than one visible date-string style in the supplied rows. Standardise the `Date` column to a proper Date data type in Power Query.
- Confirm the relationship between the date dimension and each fact-table date field. Sales order date, stock date, and return date may need separate or inactive date relationships depending on the analysis.
- Validate totals after appending the yearly sales files and before comparing sales with returns.

## 8. File inventory at a glance

| File | Type | Role |
|---|---|---|
| `Practise.pbix` | Power BI report | Main AdventureWorks sales analysis report |
| `AdventureWorks-Sales2015.csv` | CSV | 2015 sales fact data |
| `AdventureWorks-Sales2016.csv` | CSV | 2016 sales fact data |
| `AdventureWorks-Sales2017.csv` | CSV | 2017 sales fact data |
| `AdventureWorks-Returns.csv` | CSV | Returns fact data |
| `AdventureWorks-Customers.csv` | CSV | Customer dimension |
| `AdventureWorks-Products.csv` | CSV | Product dimension |
| `AdventureWorks-ProductSubcategories.csv` | CSV | Product subcategory lookup |
| `AdventureWorks-ProductCategories.csv` | CSV | Product category lookup |
| `AdventureWorks-Territories.csv` | CSV | Territory dimension |
| `AdventureWorks-Calendar.csv` | CSV | Date dimension |
| `Fill.xlsx` | Excel workbook | Fill Down / Fill Up exercises |
| `Column-from-Example.xlsx` | Excel workbook | Text split/join, cleaning, and date exercises |
| `Unpivot-Data.xlsx` | Excel workbook | Survey data and unpivot exercise |
| `JSON Column.txt.txt` | Text | JSON-in-column example |
| `NW.txt.txt` | Text | Northwind OData endpoint reference |
| `PubNub.txt` | Text | PubNub dataset/channel connection notes |
| `debug.log` | Log | Environment/debug output |

---

**README prepared from the files present in the supplied ZIP archive.** Report-page descriptions are based on the Power BI report layout and referenced fields/visual types; they describe the report structure, not the correctness of the underlying calculations or business conclusions.
