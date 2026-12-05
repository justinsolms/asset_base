# Turn off type checking for this module
# type: ignore

import sys
from operator import is_
from flask import g
from lark import logger
import numpy as np
import pandas as pd

from sqlalchemy.orm import Session

from .asset import Asset, get_asset_dict

# Get module-named logger.
import logging

logger = logging.getLogger(__name__)
# Change logging level here.
logging.basicConfig(stream=sys.stderr, level=logging.DEBUG)

class TimeSeriesProcessor():
    """ Clean and transform raw trade-daily price series into statistically
    usable price return series.

    The object identifier column name is ``asset``.

    Parameters
    ----------
    prices_df : pandas.DataFrame
        Raw trade-daily price data with column types: `asset`: asset.Asset (or
        one of it's polymorphs), `date_stamp`: pd.Timestamp, `price`: numeric.
    dividends_df : pandas.DataFrame, optional
        Dividend data with column types: `asset`: asset.Asset (or one of it's
        polymorphs), `date_stamp`: pd.Timestamp, `unadjusted_value`: numeric. If
        provided, total returns are computed. Default is `None`.
    splits_df : pandas.DataFrame, optional
        Share split data with column types: `asset`: asset.Asset (or one of it's
        polymorphs), `date_stamp`: pd.Timestamp, `numerator`: numeric,
        `denominator`: numeric. Default is `None`.
    keep_list : list[str], optional
        List of asset identifiers (in the `asset` column values) to retain
        regardless of any criteria that would otherwise cause them to be
        dropped. These should correspond to the identifier specified by
        ``keep_list_identifier``. Default is `None`.
    keep_list_identifier : str, optional
        The attribute to use for interpreting the values in ``keep_list``.
        Default is ``identity_code``. See the ``asset.get_asset_dict`` method
        for valid identifier attributes.
    reporting : bool, optional
        Flag to enable or disable processing steps that drop time-series data
        based on various criteria. When reporting we want all the data without
        pruning regardless of the criteria that would normally trigger the
        removal of time-series data during the various processing steps. Default
        is `False`.

    Notes
    -----
    In the above parameter descriptions, the `asset` column refers to the unique
    identifier for each asset. The `asset` column values may be ``asset.Asset``,
    or polymorph, instances.

    This class prepares raw price data for downstream return and risk analysis
    by performing a series of cleaning and transformation steps. The main
    processing steps are found in the ``process`` method of this class.

    TODO: Outlier Identification Proposal (not yet implemented, or maybe should not as it could mess with genuine market jumps)
    -------------------------------------
    Outliers are not removed automatically. Instead, they are identified and
    flagged in the output DataFrame for manual review. This is to avoid
    inadvertent removal of genuine market jumps which are critical to risk
    modelling. The outlier identification process is as follows:

    - Identify price transients such that outliers are removed whilst preserving
      genuine market jumps thereby preserving overall prices over time.
    - Return outliers are identified using a Z-score filter and replaced via
      linear interpolation.
    - Outliers are identified using z-scores. A typical outlier is identified
      when the z-score exceeds 3 standard deviations.

    No code has been developed for outlier removal, only identification. There
    are three completely different species that gets mixed up:

    +--------------+--------------------------+-----------+----------------+
    | Type         | Example                  | Remove?   | Why            |
    +==============+==========================+===========+================+
    | Data error   | Bad tick, 1000% jump,    | YES       | Not economic   |
    |              | missing split adj.       |           | reality        |
    +--------------+--------------------------+-----------+----------------+
    | Liquidity    | Microcap gap, stale then | Usually   | Tradability    |
    | artifact     | catch-up                 | NO        | risk           |
    +--------------+--------------------------+-----------+----------------+
    | Market shock | 2008, COVID, flash crash | NEVER     | Is the risk    |
    |              |                          |           | being modelled |
    +--------------+--------------------------+-----------+----------------+

    Most “outlier removal” accidentally deletes the third category — which is
    exactly something we wish to model. It would be best to identify outliers
    and judiciously remove only the first category by hand in, say, by entering
    them into a special outlier file TBDL.

    """

    ASSET_COLUMN = "asset"
    REQUIRED_PRICE_COLUMNS = {"asset", "date_stamp", "price"}
    REQUIRED_DIVIDEND_COLUMNS = {"asset", "date_stamp", "unadjusted_value"}
    REQUIRED_SPLIT_COLUMNS = {"asset", "date_stamp", "numerator", "denominator"}

    def __init__(
        self,
        session: Session,
        prices_df: pd.DataFrame,
        dividends_df: pd.DataFrame | None = None,
        splits_df: pd.DataFrame | None = None,
        keep_list_identifier: str = "identity_code",
        keep_list: list[str] = [],
        reporting: bool = False,
    ) -> None:
        """Initialize the TimeSeriesProcessor with type checking."""
        # Type check the session parameter
        if not isinstance(session, Session):
            raise TypeError("session must be a SQLAlchemy Session instance")
        self.session: Session = session
        
        # Type check the keep_list_identifier parameter
        if keep_list_identifier is not None and not isinstance(keep_list_identifier, str):
            raise TypeError("keep_list_identifier must be a string or None")
        self._keep_list_identifier: str = keep_list_identifier if keep_list_identifier is not None else "identity_code"
        # Type check the keep_list parameter and items
        if not isinstance(keep_list, list):
            raise TypeError("keep_list must be a list")
        if not all(isinstance(item, str) for item in keep_list):
            raise TypeError("All items in keep_list must be strings")
        
        # Get the list of asset.Asset instances from the keep_list
        keep_list_assets: list[Asset] = []
        for identifier in keep_list:
            asset_instance = self._get_asset_by_identifier(identifier)
            if asset_instance is not None:
                keep_list_assets.append(asset_instance)
                
        keep_asset_dict = get_asset_dict(session, by=keep_list_identifier, identifier_list=keep_list)
        self._keep_list: list[Asset] = list(keep_asset_dict.values())
        
        # Type check and reporting flag
        if not isinstance(reporting, bool):
            raise TypeError("reporting must be a bool")
        self.reporting: bool = reporting
        
        # Type checking prices dataframes and for duplicate asset-date_stamp pairs
        if not isinstance(prices_df, pd.DataFrame):
            raise TypeError("prices_df must be a pandas.DataFrame")
        if not self.REQUIRED_PRICE_COLUMNS.issubset(set(prices_df.columns)):
            missing = self.REQUIRED_PRICE_COLUMNS - set(prices_df.columns)
            raise ValueError(f"prices_df is missing required columns: {missing}")
        # Check for duplicates
        if prices_df.duplicated(subset=['asset', 'date_stamp']).any():
            raise ValueError("prices_df contains duplicate asset-date_stamp pairs")
        # Check that prices_df is not empty even after dropping all NaN columns
        if prices_df.dropna(subset=['price']).empty:
            raise ValueError("prices_df is empty after dropping all NaN price values")

        # Type checking dividends dataframes and for duplicate asset-date_stamp pairs
        if dividends_df is not None:
            if not isinstance(dividends_df, pd.DataFrame):
                raise TypeError("dividends_df must be a pandas.DataFrame or None")
            if not self.REQUIRED_DIVIDEND_COLUMNS.issubset(set(dividends_df.columns)):
                missing = self.REQUIRED_DIVIDEND_COLUMNS - set(dividends_df.columns)
                raise ValueError(f"dividends_df is missing required columns: {missing}")
            if dividends_df is not None and dividends_df.duplicated(subset=['asset', 'date_stamp']).any():
                raise ValueError("dividends_df contains duplicate asset-date_stamp pairs")
        
        # Type checking splits dataframes and for duplicate asset-date_stamp pairs
        if splits_df is not None:
            if not isinstance(splits_df, pd.DataFrame):
                raise TypeError("splits_df must be a pandas.DataFrame or None")
            if not self.REQUIRED_SPLIT_COLUMNS.issubset(set(splits_df.columns)):
                missing = self.REQUIRED_SPLIT_COLUMNS - set(splits_df.columns)
                raise ValueError(f"splits_df is missing required columns: {missing}")
            if splits_df is not None and splits_df.duplicated(subset=['asset', 'date_stamp']).any():
                raise ValueError("splits_df contains duplicate asset-date_stamp pairs")

        # Validate column types for each DataFrame
        def validate_column_types(
            dataframe: pd.DataFrame,
            dataframe_name: str,
            numeric_columns: tuple[str, ...],
        ) -> None:
            if not dataframe["asset"].map(lambda value: isinstance(value, Asset)).all():
                raise TypeError(
                    f"Every value in {dataframe_name}.asset must be an "
                    "asset.Asset instance or a polymorphic subclass"
                )
            if not dataframe["date_stamp"].map(
                lambda value: isinstance(value, pd.Timestamp)
            ).all():
                raise TypeError(
                    f"Every value in {dataframe_name}.date_stamp must be a pd.Timestamp"
                )
            for column in numeric_columns:
                if not pd.api.types.is_numeric_dtype(dataframe[column]):
                    raise TypeError(f"{dataframe_name}.{column} must be numeric")

        validate_column_types(prices_df, "prices_df", ("price",))
        if dividends_df is not None:
            validate_column_types(dividends_df, "dividends_df", ("unadjusted_value",))
        if splits_df is not None:
            validate_column_types(splits_df, "splits_df", ("numerator", "denominator"))

        # Assign attributes with explicit type hints
        self._prices_df: pd.DataFrame = prices_df.copy()
        self._dividends_df: pd.DataFrame | None = (dividends_df.copy() if dividends_df is not None else None)
        self._splits_df: pd.DataFrame | None = (splits_df.copy() if splits_df is not None else None)

    def set_keep_list(self, keep_list: list | None) -> None:
        """Set asset identifiers to retain regardless of later drop criteria.

        Parameters
        ----------
        keep_list : list, optional
            List of asset identifiers (matching the ``asset`` column values)
            to retain regardless of any criteria that would otherwise cause
            them to be dropped.
        """
        if keep_list is not None and not isinstance(keep_list, list):
            raise TypeError("keep_list must be a list or None")
        self._keep_list = keep_list.copy() if keep_list is not None else []

    def process(self) -> None:
        """Execute all processing steps in order.

        Steps:
        1. Validate prices
        2. Validate sampling frequency
        3. Normalize and order dates
        4. Drop NaN prices per security
        5. Check sample size adequacy potentially for correlation estimation
        6. Apply corporate actions (splits and dividends) to compute total returns
        7. Add total return index
        8. Add adjusted price columns for first and last price anchors

        """
        # Complete processing steps
        self._validate_prices()
        self._validate_sampling_frequency()
        self._rank_by_assets_and_dates()
        if self.reporting:
            pass
        else:
            self._dropna_prices()
            self._check_sample_size_adequacy()
        self._apply_corporate_actions()
        self._add_total_return_index()
        self._add_adjusted_price_columns()

    def _validate_prices(self) -> None:
        """Validate that prices are strictly positive and numeric. """
        # Check for non-numeric prices
        if not pd.api.types.is_numeric_dtype(self._prices_df['price']):
            raise TypeError("prices_df.price must be numeric")

        # Remove non-positive prices
        invalid_prices = self._prices_df[self._prices_df['price'] <= 0]
        if not invalid_prices.empty:
            raise ValueError(
                f"Found non-positive prices in prices_df for assets: "
                f"{invalid_prices['asset'].unique().tolist()}"
            )

    # Private processing step stubs (one per documented processing step)
    def _validate_sampling_frequency(self) -> None:
        """Validate price frequency is trade or daily then set to daily. """
        # Validate pandas.Dataframe sampling frequency for each asset
        # Group by asset and check sampling frequency for each group
        for asset, group in self._prices_df.groupby('asset'):
            # Sort by date to ensure proper frequency inference
            group = group.sort_values('date_stamp')

            # Infer frequency from date_stamp and process accordingly
            frequency = pd.infer_freq(group['date_stamp'])
            if frequency == 'D':
                pass
            elif frequency in ['B', 'C']:
                pass
            elif frequency is not None and pd.to_timedelta(frequency) < pd.Timedelta(days=1):
                raise ValueError(
                    f"Prices for asset {asset} are sampled at "
                    f"higher than daily frequency ({frequency}). Please downsample "
                    f"to daily frequency."
                )
            elif frequency is not None and pd.to_timedelta(frequency) > pd.Timedelta(days=1):
                raise ValueError(
                    f"Prices for asset {asset} are sampled at "
                    f"lower than daily frequency ({frequency}). Please provide "
                    f"daily frequency data."
                )
            elif frequency is None:
                # Here the time series may be almost daily and have some missing
                # days such as weekends and holidays. We check the median
                # difference between dates to infer frequency.
                # Find the median difference between consecutive dates as median
                # is more robust to outliers than mean
                date_diffs = group['date_stamp'].diff().dropna()
                if date_diffs.empty:
                    raise ValueError(
                        f"Insufficient data to determine sampling frequency for "
                        f"asset: {asset}"
                    )
                median_diff = date_diffs.median()
                # Check if median_diff corresponds to daily frequency
                if median_diff > pd.Timedelta(days=1):
                    logger.warning(
                        f"Prices for asset {asset} are not "
                        f"sampled at daily frequency. Found median difference of "
                        f"{median_diff}. You may need longer price series or higher "
                        f"frequency data."
                    )
                pass

    def _dropna_prices(self) -> None:
        """Drop samples with NaN prices."""
        group_list = []
        for asset, group in self._prices_df.groupby('asset'):
            group = group.dropna(subset=['price'])
            # Do not use update as it will not remove rows from the main DataFrame.
            # Instead create a brand new DataFrame without NaNs and assign it back.
            group_list.append(group)
        self._prices_df = pd.concat(group_list, ignore_index=True)

    def _rank_by_assets_and_dates(self) -> None:
        """Normalize `date_stamp` types, sort and deduplicate dates. """
        # Rank all DataFrames' rows by the date stamp column
        self._prices_df = self._prices_df.sort_values(by=['asset', 'date_stamp'])
        if self._dividends_df is not None and not self._dividends_df.empty:
            self._dividends_df = self._dividends_df.sort_values(by=['asset', 'date_stamp'])
        if self._splits_df is not None and not self._splits_df.empty:
            self._splits_df = self._splits_df.sort_values(by=['asset', 'date_stamp'])

    @staticmethod
    def _median_absolute_price_deviation(price_diff:pd.Series) -> tuple[float, float]:
        """Median Absolute Deviation (MAD) of price changes.

        Parameters
        ----------
        price_diff : pandas.Series
            Series of price differences.

        Returns
        -------
        float
            Median of price differences.
        float
            Adjusted Median Absolute Deviation of price differences scaled by
            1.4826 or (1/0.6745) to be comparable to standard deviation.
        """
        # Check that prices is a pandas Series
        if not isinstance(price_diff, pd.Series):
            raise TypeError("price_diff must be a pandas.Series")
        median = price_diff.median()
        mad = (price_diff - median).abs().median()
        return median, 1.4826 * mad  # Scale MAD to be comparable to std deviation

    @staticmethod
    def _modified_z_score(prices:pd.Series) -> pd.Series:
        """Compute modified Z-scores for price changes using Median/MAD.

        Parameters
        ----------
        prices : pandas.Series
            Series of prices.

        Returns
        -------
        modified_z_score : pandas.Series
            Series of modified Z-scores for price differences.

        Notes
        -----
        The modified Z-score is computed as:
            Z_i = (X_i - median) / MAD
        where MAD is the Median Absolute Deviation scaled by 1.4826 to be
        comparable to standard deviation.
        """
        # Check that prices is a pandas Series
        if not isinstance(prices, pd.Series):
            raise TypeError("prices must be a pandas.Series")
        price_diff = prices.diff()
        median, mad = TimeSeriesProcessor._median_absolute_price_deviation(price_diff)
        modified_z_score = (price_diff - median) / mad
        return modified_z_score

    def _identify_outliers(self, deviation:float=3.0) -> pd.DataFrame:
        """Identify outliers.

        Returns
        -------
        pandas.DataFrame
            DataFrame with an additional boolean column 'is_outlier' indicating
            whether each price is an outlier based on the modified Z-score.
        """
        # Check for price outliers in each group and create an outlier index
        group_list = []
        for asset, group in self._prices_df.groupby('asset'):
            # Sort by date as proper sequence is critical
            group = group.sort_values('date_stamp')
            prices = group['price'].copy()
            outlier_index = TimeSeriesProcessor._modified_z_score(prices).abs() > deviation
            group['is_outlier'] = outlier_index
            # Drop the price column as it's no longer needed
            group_list.append(group)
        return pd.concat(group_list, ignore_index=True)

    def _check_sample_size_adequacy(self, min_samples_factor:int = 10) -> None:
        """Ensure sample size is adequate for downstream analysis.

        Check that there are enough observations for reliable correlation
        matrix estimation. A rule of thumb is at least 10x as many
        observations as assets.
        """
        num_assets = self._prices_df['asset'].nunique()

        # Check each series has enough observations
        group_list = []
        for asset, group in self._prices_df.groupby('asset'):
            num_observations = group['date_stamp'].nunique()
            if num_observations < min_samples_factor * num_assets and asset not in self._keep_list:
                logger.warning(
                    f"Dropping {asset} for insufficient data: "
                    f"{num_observations} observations for {num_assets} assets. "
                    f"At least {min_samples_factor} times {num_assets} "
                    "observations are required for reliable correlation estimation."
                )
                # Drop the group with insufficient data
                continue
            else:
                group_list.append(group)
        if not group_list:
            raise ValueError(
                "No asset has sufficient data for reliable correlation estimation. "
                f"At least one asset must have at least {min_samples_factor} times "
                f"{num_assets} observations."
            )
        self._prices_df = pd.concat(group_list, ignore_index=True)

    def _apply_corporate_actions(self) -> None:
        """Apply corporate actions (dividends & splits) to compute total returns.

        Notes / conventions
        -------------------
        - `self.prices_df['price']` is assumed to be the raw exchange-listed close.
        - Dividends are assumed to be *cash per share* with ex-date == date_stamp.
        (EODHD's "unadjusted" dividend is typically this.)
        - Splits are given as numerator/denominator and interpreted as:
            s_t = numerator / denominator  (new shares per old share)
        So a 2-for-1 split => s_t = 2/1 = 2, and a 1-for-5 reverse split => 1/5.

        The per-share wealth recursion from t-1 close to t close is:
            G_t = s_t * (P_t + D_t) / P_{t-1}
            R_t = G_t - 1

        This handles dividends and splits on the same day without any ordering rules.

        Adds the following columns to `self.prices_df`:
        - 'dividend': cash dividend per share on date_stamp
        - 'split_ratio': share split ratio on date_stamp
        - 'total_return': Net total return factor G_t
        - 'prev_price': prior day's raw close price P_{t-1} (for debugging)
        """

        # Ensure canonical ordering
        self._prices_df = self._prices_df.sort_values(["asset", "date_stamp"]).copy()

        # -----------------------
        # Build dividend series
        # -----------------------
        if self._dividends_df is not None and not self._dividends_df.empty:
            div = self._dividends_df.copy()

            # Ensure expected column exists (constructor enforces it)
            # Aggregate in case multiple dividends on one date (rare but possible)
            div = (
                div.groupby(["asset", "date_stamp"], as_index=False)["unadjusted_value"]
                .sum()
                .rename(columns={"unadjusted_value": "dividend"})
            )
        else:
            div = None

        # -----------------------
        # Build split ratio series
        # -----------------------
        if self._splits_df is not None and not self._splits_df.empty:
            spl = self._splits_df.copy()

            # Basic validation / safety
            for col in ("numerator", "denominator"):
                if not pd.api.types.is_numeric_dtype(spl[col]):
                    raise TypeError(f"splits_df.{col} must be numeric")

            if (spl["numerator"] <= 0).any() or (spl["denominator"] <= 0).any():
                bad = spl[(spl["numerator"] <= 0) | (spl["denominator"] <= 0)][
                    ["asset", "date_stamp", "numerator", "denominator"]
                ]
                raise ValueError(
                    "Found non-positive split numerator/denominator. "
                    f"Bad rows:\n{bad.to_string(index=False)}"
                )

            spl["split_ratio"] = spl["numerator"] / spl["denominator"]

            # Aggregate in case multiple split-like events on same date:
            # multiply ratios (e.g., sequential actions posted same day)
            spl = (
                spl.groupby(["asset", "date_stamp"], as_index=False)["split_ratio"]
                .prod()
            )
        else:
            spl = None

        # -----------------------
        # Merge corporate actions onto prices
        # -----------------------
        df = self._prices_df.copy()

        if div is not None:
            df = df.merge(div, on=["asset", "date_stamp"], how="left")
        else:
            df["dividend"] = np.nan

        if spl is not None:
            df = df.merge(spl, on=["asset", "date_stamp"], how="left")
        else:
            df["split_ratio"] = np.nan

        # Defaults: no dividend => 0, no split => 1
        df["dividend"] = df["dividend"].fillna(0.0)
        df["split_ratio"] = df["split_ratio"].fillna(1.0)

        # -----------------------
        # Compute total return factor per asset
        # -----------------------
        out_groups = []
        for asset, group in df.groupby("asset", sort=False):
            group = group.sort_values("date_stamp").copy()

            # Prior close (raw)
            group["prev_price"] = group["price"].shift(1)

            # If prev_price missing (first obs), factor/return undefined
            # Protect against divide-by-zero just in case
            if (group["prev_price"] <= 0).any():
                bad = group[group["prev_price"] <= 0][["asset", "date_stamp", "prev_price"]]
                raise ValueError(
                    "Found non-positive prev_price after shifting (unexpected). "
                    f"Bad rows:\n{bad.to_string(index=False)}"
                )

            # Gross total return factor:
            #   G_t = s_t * (P_t + D_t) / P_{t-1}
            # Works whether or not a split and dividend occur on same day.
            group["total_return"] = np.where(
                group["prev_price"].notna(),
                (group["split_ratio"] * (group["price"] + group["dividend"])) / group["prev_price"],
                np.nan,
            )

            out_groups.append(group)

        df_out = pd.concat(out_groups, ignore_index=True)

        # Drop helper column if you don't want it hanging around
        df_out = df_out.drop(columns=["prev_price"])

        self._prices_df = df_out

    def _add_total_return_index(self) -> None:
        """Add a total return index (TRI) column. """
        # Verify that the processing step has been applied
        if 'total_return' not in self._prices_df.columns:
            raise RuntimeError(
                "Total returns not yet computed. Please run process() to apply "
                "corporate actions first."
            )
        group_list = []
        for asset, group in self._prices_df.groupby('asset'):
            group["tri"] = group["total_return"].fillna(1.0).cumprod()
            group_list.append(group)
        # Add the new adj_price columns to the main prices_df DataFrame
        df_out = pd.concat(group_list, ignore_index=True)
        # Write adj_price_first and adj_price_last back to main DataFrame
        self._prices_df = df_out

    def _add_adjusted_price_columns(self) -> None:
        """Add adjusted price columns anchored to the first and last price.

        Adds two new columns to `self.prices_df`:
        - 'adj_price_first': Adjusted price series scaled to the first raw price.
        - 'adj_price_last': Adjusted price series scaled to the last raw price.
        """
        # Verify that the processing step has been applied
        if 'total_return' not in self._prices_df.columns:
            raise RuntimeError(
                "Corporate actions not yet applied. Please run process() to apply "
                "corporate actions first."
            )

        out_groups = []
        for asset, group in self._prices_df.groupby('asset'):
            # Add adjusted price based on first price
            first_price = self._prices_df[
                self._prices_df['asset'] == asset
            ]['price'].iloc[0]
            group['adj_price_first'] = group['total_return'].fillna(1.0).cumprod() * first_price

            # Add adjusted price based on last price
            last_price = self._prices_df[
                self._prices_df['asset'] == asset
            ]['price'].iloc[-1]
            last_tri = group['total_return'].fillna(1.0).cumprod().iloc[-1]
            group['adj_price_last'] = group['total_return'].fillna(1.0).cumprod() * (last_price / last_tri)

            out_groups.append(group)

        # Add the new adj_price columns to the main prices_df DataFrame
        df_out = pd.concat(out_groups, ignore_index=True)
        # Write adj_price_first and adj_price_last back to main DataFrame
        self._prices_df = df_out

    def get_date_index(self) -> pd.DatetimeIndex:
        """Get unique sorted date index across all assets.

        Returns
        -------
        pandas.DatetimeIndex
            DatetimeIndex of unique sorted dates across all assets in the
            ``asset`` column.
        """
        date_index: pd.DatetimeIndex = pd.DatetimeIndex(
            sorted(self._prices_df['date_stamp'].unique())
        )
        return date_index

    def get_raw_price_info_dataframe(self) -> pd.DataFrame:
        """Get the internal price information DataFrame.

        Returns
        -------
        pandas.DataFrame
            The internal price information DataFrame containing columns such as
            the identifier column 'asset', 'date_stamp',
            'price', 'dividend',
            'split_ratio', and if corporate actions have been applied then also
            'total_return', 'tri', 'adj_price_first', and 'adj_price_last'.

        Note
        ----
        This DataFrame is the result of processing the raw price data and may
        include additional columns depending on if the ``process`` method has
        been executed. It is recommended to run the ``process`` method before
        calling this method to ensure that the returned DataFrame includes all
        processed and adjusted price information.
        """
        return self._prices_df.copy()

    def get_pivoted_price_info_dataframes_dict(self) -> dict[str, pd.DataFrame]:
        """Pivot price info to date_stamp index and identifier column labels.

        FIXME: Really rubbish description, should be improved to clearly explain the structure of the returned dictionary.
        Takes the internal prices information DataFrame with an identifier
        column plus a 'date_stamp' column and returns a
        separate pivoted DataFrame for each data column in a dict with the price
        information columns as keys. The pivoted DataFrames have 'date_stamp' as
        the index, identifier values as column labels, and the data column
        values as the cell values.

        This is useful for transforming long-format time series data (as produced
        by the get_* methods) into wide-format matrices suitable for correlation
        analysis, visualization, or other cross-sectional operations.

        Returns
        -------
        dict[str, pd.DataFrame]
            FIXME: Really rubbish description, should be improved to clearly explain the structure of the returned dictionary.
            Dictionary mapping column names to pivoted DataFrames. Each pivoted
            DataFrame has 'date_stamp' as index, identifier values as columns
            (for example, Asset instances), and the corresponding price
            information data column labels as values.

        Note
        ----
        If the ``process`` method has not been run yet, the pivoted DataFrames
        will be based on the raw price data without corporate action
        adjustments. It is recommended to run the ``process`` method before
        calling this method to ensure that the pivoted DataFrames include the
        fully processed and adjusted price series.

        Raises
        ------
        TypeError
            If df is not a pandas.DataFrame.
        ValueError
            If required columns are missing or no data columns are present.

        Examples
        --------
        >>> df = pd.DataFrame({
        ...     'asset': ['AAPL', 'AAPL', 'MSFT', 'MSFT'],
        ...     'date_stamp': pd.to_datetime(['2020-01-01', '2020-01-02',
        ...                                    '2020-01-01', '2020-01-02']),
        ...     'price': [100.0, 101.0, 200.0, 202.0],
        ...     'total_return': [1.0, 1.01, 1.0, 1.01]
        ... })
        >>> pivoted = TimeSeriesProcessor.pivot_dataframes(df)
        >>> pivoted['price']
        asset  AAPL   MSFT
        date_stamp
        2020-01-01     100.0  200.0
        2020-01-02     101.0  202.0
        """
        df = self.get_raw_price_info_dataframe()

        required_cols = {self.ASSET_COLUMN, 'date_stamp'}

        # Identify data columns (everything except identifier columns and date_stamp)
        data_columns = [col for col in df.columns if col not in required_cols]

        if not data_columns:
            raise ValueError(
                "DataFrame must have at least one data column beyond "
                "the identifier columns and 'date_stamp'"
            )

        # Create a pivoted DataFrame for each data column
        pivoted_dfs = {}
        for col in data_columns:
            pivoted = df.pivot(
                index='date_stamp',
                columns=self.ASSET_COLUMN,
                values=col
            )
            pivoted_dfs[col] = pivoted

        return pivoted_dfs

    @staticmethod
    def concat(tsp_list: list['TimeSeriesProcessor']) -> "TimeSeriesProcessor":
        """Concatenate multiple TimeSeriesProcessor instances.

        Parameters
        ----------
        tsp_list : list of TimeSeriesProcessor
            List of TimeSeriesProcessor instances to concatenate.

        Returns
        -------
        TimeSeriesProcessor
            A new TimeSeriesProcessor instance containing the concatenated data
            and unique keep-list identifiers in their first-seen order.

        Raises
        ------
        TypeError
            If any item in tsp_list is not a TimeSeriesProcessor instance.
        ValueError
            If tsp_list is empty or reporting values differ.
        """
        # FIXME: Concatenation must concatenate keep list attributes
        # FIXME: Concatenation must concatenate reporting attributes
        if not all(isinstance(tsp, TimeSeriesProcessor) for tsp in tsp_list):
            raise TypeError("All items in tsp_list must be TimeSeriesProcessor instances")

        # The tsp_list may not be empty
        if not tsp_list:
            raise ValueError("tsp_list cannot be empty")

        # Ensure all TimeSeriesProcessor instances have the same keep_list_identifier
        combined_keep_list_identifier = tsp_list[0]._keep_list_identifier
        if any(tsp._keep_list_identifier != combined_keep_list_identifier for tsp in tsp_list):
            raise ValueError("All TimeSeriesProcessor instances must have the same keep_list_identifier.")

        # Combine keep lists from all TimeSeriesProcessor instances, ensuring uniqueness
        combined_keep_list = []
        for tsp in tsp_list:
            for asset in tsp._keep_list:
                if asset not in combined_keep_list:
                    combined_keep_list.append(asset)

        # Ensure all TimeSeriesProcessor instances have the same reporting attribute
        combined_reporting_bool = tsp_list[0].reporting
        if any(tsp.reporting != combined_reporting_bool for tsp in tsp_list):
            raise ValueError("All TimeSeriesProcessor instances must have the same reporting attribute value.")

        # Exclude DataFrame concatenation with empty prices
        prices_dfs = [
            tsp._prices_df for tsp in tsp_list if tsp._prices_df
            is not None and not tsp._prices_df.empty
        ]
        combined_prices = pd.concat(prices_dfs, ignore_index=True)

        combined_dividends = None
        if any(tsp._dividends_df is not None for tsp in tsp_list):
            dividend_dfs = [
                tsp._dividends_df for tsp in tsp_list if tsp._dividends_df
                is not None and not tsp._dividends_df.empty
            ]
            combined_dividends = pd.concat(dividend_dfs, ignore_index=True)

        combined_splits = None
        if any(tsp._splits_df is not None for tsp in tsp_list):
            split_dfs = [
                tsp._splits_df for tsp in tsp_list if tsp._splits_df
                is not None and not tsp._splits_df.empty
            ]
            combined_splits = pd.concat(split_dfs, ignore_index=True)

        return TimeSeriesProcessor(
            prices_df=combined_prices,
            dividends_df=combined_dividends,
            splits_df=combined_splits,
            keep_list_identifier=combined_keep_list_identifier,
            keep_list=combined_keep_list,
            reporting=combined_reporting_bool
        )
