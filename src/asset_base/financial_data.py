# Turn off type checking for this module
# type: ignore

"""Financial data source management.

Copyright (C) 2015 Justin Solms <justinsolms@gmail.com>.
This file is part of the asset_base module.
The asset_base module can not be modified, copied and/or
distributed without the express permission of Justin Solms.

This module provides static data for domicile and currency data as well as
securities basic data. The module can use various data financial data feed APIs
but currently only the EOFHistoricalData.com API is implemented. The module
conditions API data with formats and naming conventions appropriate to the
``asset_base`` module requirements. Internally it makes use of renaming
dictionaries for ease of maintenance.


"""
import datetime
import json
from re import split

import pandas as pd
import os

# Abstract base class.
import abc

from typing import Optional

from asset_base.eod_historical_data import Exchanges, MultiHistorical
from asset_base.exceptions import _BaseException, TimeSeriesNoData
from asset_base.__init__ import get_data_path

# Get module-named logger.
import logging

logger = logging.getLogger(__name__)


class DumpReadError(_BaseException):
    """Dump file not found or could not be read."""


class _Feed(object, metaclass=abc.ABCMeta):
    """Financial data feed abstract base class.

    Parameters
    ----------
    testing : bool, optional
        Set to `True` for testing. This controls specifics in a way that
        avoids testing data clashes with, and possible overwriting of, the
        operational data.

    """

    _CLASS_TEST_DATA_PATH = "test_data_path"

    @abc.abstractmethod
    def get_class_data_path(self) -> Optional[str]:
        """Abstract method to get the class data path."""
        pass

    def __init__(self, testing=False):
        """Instance initialization."""
        # Avoid conflict and overwriting with operational and testing data
        if testing:
            self._class_data_path = self._CLASS_TEST_DATA_PATH
        else:
            self._class_data_path = self.get_class_data_path()

        # Do not call superclass __init__ as its messes with the paths. Here we
        # use the `var` path instead of the `data` path.

        # Make the absolute var path for writing. Overwrites the
        # `_abs_data_path` of the parent class.
        if self._class_data_path is not None:
            self._abs_data_path = get_data_path(self._class_data_path)
            self.makedir()

    def _path(self, file_name: str = "") -> str:
        """Absolute data path schema with optional file name.

        Parameters
        ----------
        file_name : str, optional
            Return the name of the file to be found at the full path. If none
            is provided then only the folder path is returned.
        """
        if not hasattr(self, "_abs_data_path"):
            raise RuntimeError(
                "The _abs_data_path attribute is not set. "
                "Call the makedir() method to set it."
            )
        if file_name:
            path = os.path.join(self._abs_data_path, file_name)
        else:
            path = self._abs_data_path

        return path

    def makedir(self):
        """Make path if not exist."""
        # Note that not all subclasses have class data path set
        class_data_path = self.get_class_data_path()
        abs_data_path = get_data_path(class_data_path)
        # Make directory if not existing
        if not os.path.isdir(abs_data_path):
            logger.debug("Created folder %s", abs_data_path)
            os.makedirs(abs_data_path)
        # The path will now exist
        self._abs_data_path = abs_data_path


class Dump(_Feed):
    """Dump and read re-usable content to and from disk files.

    The destination folder is `data/dump`.

    The dumper uses a dump_dict : dict of pandas.DataFrame, with the key the
    CSV dump file prefix when dumping (writing), for the same reason it uses
    a list of file name prefixes for reading. The reason is that this class
    was originally designed to work with multiple class dumps at once.

    """
    _CLASS_TEST_DATA_PATH = "testing_dumps"

    def get_class_data_path(self) -> Optional[str]:
        """Return the class data path."""
        return "dumps"

    def __init__(self, testing=False):
        """Instance initialization.

        Parameters
        ----------
        testing : bool, optional
            Set to `True` for testing. This controls specifics in a way that
            avoids testing data clashes with, and possible overwriting of, the
            operational data.

        """
        super().__init__(testing=testing)

    def write(self, dump_dict):
        """Write a mapping of class names to ``pandas.DataFrame`` files.

        Each entry in ``dump_dict`` is written as a pickle file named
        ``"<key>.pandas.dataframe.pkl"`` under this dumper's data directory.
        Keys are typically class names (for example ``"ListedEquity"``,
        ``"ListedEOD"``) so that corresponding :meth:`read` calls can
        reconstruct the mapping.

        Parameters
        ----------
        dump_dict : dict of pandas.DataFrame
            Mapping from a string key to the DataFrame to be dumped.
        """
        for key, item in list(dump_dict.items()):
            file_name = f"{key}.pandas.dataframe.pkl"
            path = self._path(file_name)
            item.to_pickle(path)
            logger.info(f"Dumped class {key} to {path}")

    def read(self, key_name_list):
        """Read one or more dumped ``pandas.DataFrame`` objects.

        For each name in ``key_name_list`` a file named
        ``"<name>.pandas.dataframe.pkl"`` is loaded from this dumper's data
        directory and returned in a dictionary keyed by that same name.

        Parameters
        ----------
        key_name_list : list of str
            Iterable of keys previously used in :meth:`write`.

        Returns
        -------
        dict of pandas.DataFrame
            Mapping from key name to the loaded DataFrame.
        """
        dump_dict = dict()
        for name in key_name_list:
            file_name = f"{name}.pandas.dataframe.pkl"
            path = self._path(file_name)
            dump_dict[name] = pd.read_pickle(path)
            logger.debug("Read dump file %s", path)

        return dump_dict

    def delete(self):
        """Delete the dump folder contents.

        Note
        ----
        The dump folder is NOT deleted as this is too destructive and could
        cause issues with methods that assume a valid folder. The folder is kept
        but its contents are deleted.

        """
        path = self._path()
        if not os.path.exists(path):
            # Check that the dump folder exists as it should have been created
            # at class initialization
            raise RuntimeError(
                "The dump folder does not exist. "
                "The makedir() call from the  __init__ method should have created it."
            )

        # First delete all the folder content files.
        file_name_list = os.listdir(path)
        for file_name in file_name_list:
            path = self._path(file_name)
            os.remove(path)
            logger.debug("Deleted dump file %s", path)

    def exists(self, key_name):
        """Check if dump file exists for the given key_name.

        Parameters
        ----------
        key_name : str
            The string used for dict key in the `write()` method.

        Returns
        -------
        bool
            True if dump file exists for the class.
        """
        file_name = f"{key_name}.pandas.dataframe.pkl"
        path = self._path(file_name)
        return os.path.exists(path)


class Static(_Feed):
    """Static data feed class.

    This class provides static data needed for the ``asset`` module such as:

        * Currency information.
        * Domicile information.
        * World exchange information.

    """

    def get_class_data_path(self) -> Optional[str]:
        """Return the class data path."""
        return "static"

    def __init__(self):
        """Instance initialization."""
        super().__init__()

    def get_currency(self):
        """Fetch currencies from the local file."""
        file_name = "CurrencyCountry.csv"
        path = self._path(file_name)

        column_dict = {
            "CurrencyCode": "ticker",
            "CurrencyName": "name",
            "CountryCode": "country_code",
        }

        # Read the data. # Gotcha: CountryCode "NA" for Namibia in csv becomes
        # NaN.
        logger.debug("Fetching currency data from {}.".format(path))
        data = pd.read_csv(path, na_filter=False)

        # Extract by columns name and rename to a standard. This is also then a
        # check for expected columns.
        data = data[list(column_dict.keys())]
        data.rename(columns=column_dict, inplace=True)

        # Convert multiple country codes to a list.
        country_codes_list = list()
        data_thinned = data.drop_duplicates(subset="ticker").copy()
        for ticker in data_thinned["ticker"]:
            mask = data["ticker"] == ticker
            country_codes = data[mask]["country_code"].tolist()
            country_codes = ",".join(country_codes)
            country_codes_list.append(country_codes)
        data_thinned["country_code_list"] = country_codes_list
        data = data_thinned.drop(columns="country_code")

        return data

    def get_domicile(self):
        """Fetch domicile from the local file."""
        file_name = "CurrencyCountry.csv"
        path = self._path(file_name)

        column_dict = {
            "CountryCode": "country_code",
            "CountryName": "country_name",
            "CurrencyCode": "currency_ticker",
            # Currency name not important here as all currency instances exit
        }

        # Read the data. # Gotcha: CountryCode "NA" for Namibia in csv becomes
        # NaN.
        logger.debug("Fetching domicile data from {}.".format(path))
        data = pd.read_csv(path, na_filter=False)

        # Extract by columns name and rename to a standard. This is also then a
        # check for expected columns.
        data = data[list(column_dict.keys())]
        data.rename(columns=column_dict, inplace=True)

        return data

    def get_exchange(self):
        """Fetch exchanges from the local file."""
        file_name = "EODExchanges.csv"
        path = self._path(file_name)

        column_dict = {
            "MIC": "mic",
            "CountryCode": "country_code",
            "ExchangeName": "exchange_name",
            "EODCode": "eod_code",
        }

        # Read the data. # Gotcha: CountryCode "NA" for Namibia in csv becomes
        # NaN.
        logger.debug("Fetching exchange data from {}.".format(path))
        data = pd.read_csv(path, na_filter=False)

        # Extract by columns name and rename to a standard. This is also then a
        # check for expected columns.
        data = data[list(column_dict.keys())]
        data.rename(columns=column_dict, inplace=True)

        return data


class StaticIndices(_Feed):
    """Static index data reading class for reading indices from data files.

    This class provides static data needed for the ``asset`` module such as:

        * Index mete-data.
        * Index time series.

    """

    def get_class_data_path(self) -> Optional[str]:
        """Return the class data path."""
        return "static_time_series"

    def __init__(self):
        """Instance initialization."""
        super().__init__()

    def get_indices_meta(self, **kwargs):
        """Fetch indices mete data from the feeds."""
        file_name = "IndicesMeta.csv"
        path = self._path(file_name)

        column_dict = {
            "Name": "index_name",
            "Code": "ticker",
            "Currency": "currency_code",
            "TRI": "total_return",
        }

        with open(path) as stream:
            data = pd.read_csv(stream)

        # If no data then just return a simple empty pandas DataFrame.
        if data.empty:
            raise Exception(f"Expected index data but found file {path} empty.")
        #  Reset the index as we need to form here on treat the index as
        # column data. The security and date info is in the index
        data.reset_index(inplace=True)
        # Extract by columns name and rename to a standard. This is also
        # then a check for expected columns.
        data = data[list(column_dict.keys())]
        data.rename(columns=column_dict, inplace=True)

        # Mark the data as static (non feed API).
        data["static"] = True

        return data

    def get_indices(self, index_list, **kwargs):
        """Get historical EOD for a specified list of indices.

        This method fetches the data from the specified feed.

        index_list : list of .asset_base.Index instances
            A list of forex for which data are required.

        """
        # Column renaming dict
        column_dict = {
            "Name": "index_name",
            "Code": "ticker",
            "Currency": "currency_code",
            "TRI": "total_return",
        }

        # Look for files with INDX.<index ticker>.csv
        data_list = list()
        tickers = [index.ticker for index in index_list]
        for ticker in tickers:
            file_name = f"INDX.{ticker}.csv"
            path = self._path(file_name)
            # Read CSV history file
            with open(path) as file:
                data = pd.read_csv(file)
            # Try extract by columns names and rename to a standard. This is
            # also then a check for expected columns.
            try:
                data = data[list(column_dict.keys())]
            except KeyError:
                raise KeyError(f"Error in column headers for file {path}")
            else:
                data.rename(columns=column_dict, inplace=True)
            # Append to list for concatenation into one pandas.DataFrame
            data_list.append(data)
        data = pd.concat(data_list, axis="index")
        # Condition date
        data["date_stamp"] = pd.to_datetime(data["date_stamp"])

        return data


class MetaData(_Feed):
    """Provide fundamental and meta-data of the working universe securities.
    
    Methods to fetch financial instrument meta-data such as ticker, ISIN, name,
    and other relevant attributes are (or will be) housed in this class.
    
    """

    def get_class_data_path(self) -> Optional[str]:
        """Return the class data path."""
        return "static"

    def __init__(self):
        """Instance initialization."""
        super().__init__()

    def get_dividend_events(self):
        """Return validated payout policy changes, ordered by effective date."""
        with open(self._path("dividend_events.json"), encoding="utf-8") as file:
            events = json.load(file)
        if not isinstance(events, list):
            raise ValueError("Dividend events must be a list.")
        result = []
        seen = set()
        for event in events:
            if not isinstance(event, dict) or set(event) != {"isin", "effective_date", "paid_out"}:
                raise ValueError(f"Invalid dividend event: {event!r}")
            isin, effective_date, paid_out = (
                event["isin"], event["effective_date"], event["paid_out"]
            )
            if not isinstance(isin, str) or not isin.strip() or type(paid_out) is not bool:
                raise ValueError(f"Invalid dividend event: {event!r}")
            if not isinstance(effective_date, str):
                raise ValueError(f"Invalid dividend event date: {effective_date!r}")
            try:
                parsed_date = datetime.date.fromisoformat(effective_date)
            except ValueError as exc:
                raise ValueError(f"Invalid dividend event date: {effective_date!r}") from exc
            if parsed_date.isoformat() != effective_date:
                raise ValueError(f"Invalid dividend event date: {effective_date!r}")
            key = (isin, parsed_date)
            if key in seen:
                raise ValueError(f"Duplicate dividend event for {isin} on {parsed_date}.")
            seen.add(key)
            result.append({"isin": isin, "effective_date": parsed_date, "paid_out": paid_out})
        return sorted(result, key=lambda event: event["effective_date"])

    def get_dividend_payouts(self, observations):
        """Resolve ``(isin, date)`` pairs against ETF baselines and events."""
        observations = list(observations)
        if not observations:
            return []
        metadata = self.get_etfs_meta()
        baselines = {}
        for row in metadata.itertuples(index=False):
            if not isinstance(row.distributions, bool):
                raise ValueError(f"Invalid distributions baseline for {row.isin}: {row.distributions!r}")
            baselines[row.isin] = row.distributions
        events_by_isin = {}
        for event in self.get_dividend_events():
            events_by_isin.setdefault(event["isin"], []).append(event)

        payouts = []
        for isin, date_stamp in observations:
            if pd.isna(date_stamp):
                raise ValueError(f"Invalid dividend date for {isin}: {date_stamp!r}")
            if isinstance(date_stamp, datetime.datetime):
                date_stamp = date_stamp.date()
            if not isinstance(date_stamp, datetime.date):
                raise ValueError(f"Invalid dividend date for {isin}: {date_stamp!r}")
            paid_out = baselines.get(isin)
            for event in events_by_isin.get(isin, []):
                if event["effective_date"] > date_stamp:
                    break
                paid_out = event["paid_out"]
            if paid_out is None:
                raise ValueError(f"No dividend payout policy for {isin} on {date_stamp}.")
            payouts.append(paid_out)
        return payouts

    def get_etfs_meta(self, **kwargs):
        """Fetch JSE securities mata-data from a local file.

        Raises
        ------
        ValueError
            If duplicate entries are found in the expected unique columns of the
            data.

        """
        universe_file_name = "ETFMeta.csv"
        path = self._path(universe_file_name)

        # Columns to keep and rename to a standard. This is also then a check
        # for expected columns.
        column_dict = {
            "mic": "mic",
            "ticker": "ticker",
            "name": "listed_name",
            "status": "status",
            "distributions": "distributions",
            "asset_class": "asset_class",
            "locality": "locality",
            "quote_units": "quote_units",
            "industry_class": "industry_class",
            "industry_code": "industry_code",
            "industry_name": "industry_name",
            "isin": "isin",
            "issuer_domicile": "issuer_domicile_code",
            "issuer_name": "issuer_name",
            "sector_code": "sector_code",
            "sector_name": "sector_name",
            "sub_sector_code": "sub_sector_code",
            "sub_sector_name": "sub_sector_name",
            "super_sector_code": "super_sector_code",
            "super_sector_name": "super_sector_name",
            "ter": "ter",
        }
        # List of columns to check for duplicates. Note these are the renamed
        # column labels.
        duplicate_check_list = [
            # Delisted securities may have the same name as currently listed
            'status.listed_name',
            # Ticker is not unique across exchanges, but the combination of mic and ticker should be unique.
            'mic.ticker',
            # ISIN is the unique identifier for securities and should be unique across the data
            'isin'
            ]

        # Read the data. # Gotcha: CountryCode "NA" for Namibia in csv becomes
        # NaN.
        logger.debug("Fetching JSE ETFs meta-data from {}.".format(path))

        # Read data with proper dat typing
        data = pd.read_csv(
            path,
            na_filter=False,
        )

        # Extract by columns name and rename to a standard. This is also then a
        # check for expected columns.
        data = data[list(column_dict.keys())]
        data.rename(columns=column_dict, inplace=True)

        # Check for the word "ETF" in the listed_name, if present then remove it and
        # add it back to the end of the name, else just add it to the end of the
        # name.
        data["listed_name"] = data["listed_name"].apply(
            lambda x: x.replace("ETF", "").strip() + " ETF" if "ETF" in x else x + " ETF"
        )

        # To avoid database listed_name clashes between Issuers and their shares we
        # append f" ({mic})" to the listed_name. This is to avoids
        # name clashes between Issuer and security names.
        data["listed_name"] = data.apply(
            lambda row: f"{row['listed_name']} ({row['mic']})", axis=1
        )

        # Mark delisted securities by appending " (delisted)" to the
        # listed_name. This is to avoid name clashes between listed and delisted
        # securities with the same name which can happen in practice.
        data["listed_name"] = data.apply(
            lambda row: f"{row['listed_name']} (delisted)" if row["status"] == "delisted" else row["listed_name"],
            axis=1
        )

        # Check for duplicates in the data and raise an error if found
        for item in duplicate_check_list:
            if '.' in item:
                # For columns with dot notation we need to check for duplicates
                # in the combined column. For example 'mic.ticker' is a
                # combination of 'mic' and 'ticker' columns.
                sub_columns = item.split('.')
                if data.duplicated(subset=sub_columns).any():
                    duplicates = data[data.duplicated(subset=sub_columns, keep=False)].index.tolist()
                    row_nums = [int(dup) + 2 for dup in duplicates]  # Adjust for header and zero indexing
                    raise ValueError(f"Duplicate entries in rows {row_nums} found in column {item} of file {path}.")
            else:
                column = item
                if data.duplicated(subset=[column]).any():
                    duplicates = data[data.duplicated(subset=[item], keep=False)].index.tolist()
                    row_nums = [int(dup) + 2 for dup in duplicates]  # Adjust for header and zero indexing
                    raise ValueError(f"Duplicate entries in rows {row_nums} found in column {item} of file {path}.")

        return data

    def get_indices(self, feed="EOD", **kwargs) -> pd.DataFrame:
        """Fetch indices mete data from the feeds."""

        if feed == "EOD":
            feed = Exchanges()
            # Columns to keep and rename to a standard. This is also then a check
            # for expected columns.
            column_dict = {
                "Name": "index_name",
                "Code": "ticker",
                "Currency": "currency_code",
            }
            # Try fetch the data form the feed
            data = feed.get_indices()
            logger.debug("Got Indices meta data.")
            # If no data then just return a simple empty pandas DataFrame.
            if data.empty:
                return pd.DataFrame([])
            #  Reset the index as we need to form here on treat the index as
            # column data. The security and date info is in the index
            data.reset_index(inplace=True)
            # Extract by columns name and rename to a standard. This is also
            # then a check for expected columns.
            data = data[list(column_dict.keys())]
            data.rename(columns=column_dict, inplace=True)
        else:
            raise Exception("Feed {} not implemented.".format(feed))

        return data

    # TODO: Add get_exchanges method
    # TODO: Add get_exchange_symbols method


class History(_Feed):
    """Provide securities historical data from data feeds.

    This class manages
    """

    def get_class_data_path(self) -> str:
        """Return the class data path."""
        return ""  # Undefined at tis class level

    def __init__(self):
        """Instance initialization."""
        super().__init__()

    @staticmethod
    def date_preprocessor(obj_list, from_date, to_date, series):
        """Get date ranges based on arguments and last available data series.

        Parameters
        ----------
        obj_list : .asset.Base (or polymorph child class)
            The list of asset instances for which the last data series date
            should be queried.
        from_date : datetime.date
            If provided then a list of `len(obj_list) * [from_date]` is
            returned. If a ``from_date`` argument is not provided then the time
            series of each ``Asset`` in the ``obj_list`` is inspected and the
            ``from_date`` generated according to the last available data date
            of the ``Asset``'s time series.
        from_date : datetime.date
            If provided then a list of `len(obj_list) * [to_date]` is returned.
            If not provided then the date returned shall be that of today.
        series : str
            A string indicator of the type of series required ('eod',
            'dividend', 'forex', 'index').

        Returns
        -------
        from_date_list
            The list of `from_dates` the length of ``obj_list``. Each date is the
            last available date of the relevant time series of the corresponding
            ``Asset`` instance in ``obj_list`` if the ``from_date`` argument
            is not provided. If the ``from_date`` argument is provided then the
            list is `len(obj_list) * [from_date]`. If there is no data for an
            ``Asset`` instance then the corresponding entry in the list is
            `None`.
        to_date_list
            The list of `to_dates` the length of ``obj_list``.

        """
        # From date list, one per Asset instance
        if from_date is None:
            # for each `Asset` object in the list default to the last data date
            # for the Asset object
            from_date_list = list()
            for asset in obj_list:
                try:
                    match series:
                        case "eod" | "forex" | "index":
                            from_date = asset.get_last_eod_date()
                        case "dividend":
                            from_date = asset.get_last_dividend_date()
                        case "split":
                            from_date = asset.get_last_split_date()
                        case _:
                            raise ValueError(
                            f"Unexpected value {series} for `series` argument."
                            )
                except TimeSeriesNoData:
                    from_date = None
                from_date_list.append(from_date)
        else:
            from_date_list = [from_date] * len(obj_list)

        if to_date is None:
            # Default to today
            to_date_list = [datetime.date.today()] * len(obj_list)
        else:
            to_date_list = [to_date] * len(obj_list)

        return from_date_list, to_date_list

    def get_trade_eod(self, asset_list, from_date=None, to_date=None, feed="EOD") -> pd.DataFrame:
        """Get historical EOD trade data for a specified list of securities.

        This method fetches the data from the specified feed.

        asset_list : list of .asset_base.Listed or child classes
            A list of securities that are listed and traded.
        from_date : datetime.date, optional
            Inclusive start date of historical data. If not provided then the
            date is set to the ``asset.Asset.get_last_eod_date()`` date for each
            asset in the ``asset_list`` argument.
        to_date : datetime.date, optional
            Inclusive end date of historical data. If not provide then the date
            is set to today.
        feed : str
            The data feed module to use:
                'EOD' - eod_historical_data

        Returns
        -------
        pandas.DataFrame
            A pandas DataFrame with the historical data for the specified
            securities and date ranges. The DataFrame has the following columns:
                'date_stamp', 'isin', 'adjusted_close', 'close', 'high', 'low',
                'open', 'volume'. The 'isin' column is the ISIN code of the
                security. and is key to identifying the security the time series
                belongs to.
            The DataFrame is empty if no data was found.

        """
        # Generate (or default) date list with date ranges for each asset.
        from_date_list, to_date_list = self.date_preprocessor(
            asset_list, from_date, to_date, series="eod"
        )

        # Assemble symbol list
        symbol_list = list()
        for sec, from_date, to_date in zip(asset_list, from_date_list, to_date_list):
            symbol_list.append((sec.ticker, sec.exchange.eod_code, from_date, to_date))

        # Pick feed
        if feed == "EOD":
            feed = MultiHistorical()
            # Columns to keep and rename to a standard. This is also then a check
            # for expected columns.
            column_dict = {
                "date": "date_stamp",
                "ticker": "ticker",
                "exchange": "mic",
                "adjusted_close": "adjusted_close",
                "close": "close",
                "high": "high",
                "low": "low",
                "open": "open",
                "volume": "volume",
            }
            data = feed.get_eod(symbol_list)
            logger.debug("Got EOD data.")
            # If no data then just return a simple empty pandas DataFrame.
            if data.empty:
                return pd.DataFrame([])
            #  Reset the index as we need to form here on treat the index as
            # column data. The security and date info is in the index
            data.reset_index(inplace=True)
            # Extract by columns name and rename to a standard. This is also
            # then a check for expected columns.
            data = data[list(column_dict.keys())]
            data.rename(columns=column_dict, inplace=True)
            # Replace EODHistoricalData.com's exchange codes (the mic column)
            # with exchange MICs
            eod_to_mic_dict = dict(
                [(s.exchange.eod_code, s.exchange.mic) for s in asset_list]
            )
            data.replace({"mic": eod_to_mic_dict}, inplace=True)
            # Augment the ticker-mic with the matching ISIN code
            mic_ticker_to_isin_dict = dict(
                [((s.exchange.mic, s.ticker), s.isin) for s in asset_list]
            )
            data["_key"] = data[["mic", "ticker"]].to_records(index=False).tolist()
            data["isin"] = data["_key"].map(mic_ticker_to_isin_dict)
            # These columns are expected by asset_base
            data.drop(columns=["_key", "mic", "ticker"], inplace=True)
            # Condition date
            data["date_stamp"] = pd.to_datetime(data["date_stamp"])
        else:
            raise Exception("Feed {} not implemented.".format(feed))

        return data

    def get_dividends(self, asset_list, from_date=None, to_date=None, feed="EOD") -> pd.DataFrame:
        """Get historical dividends for a list of securities.

        This method fetches the data from the specified feed.

        asset_list : list of .asset_base.Listed or child classes A list of
            securities that are listed and traded.
        from_date : datetime.date, optional
            Inclusive start date of historical data. If not provided then the
            date is set to the ``asset.ListedEquity.get_last_dividend_date()``
            date for each asset in the ``asset_list`` argument.
        to_date : datetime.date, optional
            Inclusive end date of historical data. If not provide then the date
            is set to today.
        feed : str
            The data feed module to use:
                'EOD' - eod_historical_data

        Returns
        -------
        pandas.DataFrame
            A pandas DataFrame with the historical data for the specified
            securities and date ranges. The DataFrame has the following columns:
                'date_stamp', 'isin', 'declaration_date', 'payment_date',
                'period', 'record_date', 'unadjusted_value', 'adjusted_value'.
                The 'isin' column is the ISIN code of the security and is key to
                identifying the security the time series belongs to.
            The DataFrame is empty if no data was found.

        """
        # Generate date list with date ranges for each asset.
        from_date_list, to_date_list = self.date_preprocessor(
            asset_list, from_date, to_date, series="dividend"
        )

        # Assemble symbol list
        symbol_list = list()
        for sec, from_date, to_date in zip(asset_list, from_date_list, to_date_list):
            symbol_list.append((sec.ticker, sec.exchange.eod_code, from_date, to_date))

        # Pick feed
        if feed == "EOD":
            feed = MultiHistorical()
            # Columns to keep and rename to a standard. This is also then a check
            # for expected columns.
            column_dict = {
                "date": "date_stamp",
                "ticker": "ticker",
                "exchange": "mic",
                "currency": "currency",
                "declarationDate": "declaration_date",
                "paymentDate": "payment_date",
                "period": "period",
                "recordDate": "record_date",
                "unadjustedValue": "unadjusted_value",
                "value": "adjusted_value",
            }
            # Columns to treat as dates and convert to pandas datetime format.
            # This is also then a check for expected columns.
            date_columns_list = [
                "date_stamp",
                "declaration_date",
                "payment_date",
                "record_date",
            ]
            data = feed.get_dividends(symbol_list)
            logger.debug("Got dividend data.")
            # If no data then just return a simple empty pandas DataFrame.
            if data.empty:
                return pd.DataFrame([])
            #  Reset the index as we need to from here on treat the index as
            # column data. The security and date info is in the index
            data.reset_index(inplace=True)
            # Extract by columns name and rename to a standard. This is also
            # then a check for expected columns.
            data = data[list(column_dict.keys())]
            data.rename(columns=column_dict, inplace=True)
            # Replace EODHistoricalData.com's exchange codes (the mic column)
            # with exchange MICs
            eod_to_mic_dict = dict(
                [(s.exchange.eod_code, s.exchange.mic) for s in asset_list]
            )
            data.replace({"mic": eod_to_mic_dict}, inplace=True)
            # Augment the ticker-mic with the matching ISIN code using a mapping
            # dictionary
            mic_ticker_to_isin_dict = dict(
                [((s.exchange.mic, s.ticker), s.isin) for s in asset_list]
            )
            data["_key"] = data[["mic", "ticker"]].to_records(index=False).tolist()
            data["isin"] = data["_key"].map(mic_ticker_to_isin_dict)
            # These columns are expected by asset_base
            data.drop(columns=["_key", "mic", "ticker"], inplace=True)
            # Condition date
            for column in date_columns_list:
                data[column] = pd.to_datetime(data[column])
        else:
            raise Exception("Feed {} not implemented.".format(feed))

        return data

    def get_splits(self, asset_list, from_date=None, to_date=None, feed="EOD") -> pd.DataFrame:
        """Get historical splits for a list of securities.

        This method fetches the data from the specified feed.

        asset_list : list of .asset_base.Listed or child classes A list of
            securities that are listed and traded.
        from_date : datetime.date, optional
            Inclusive start date of historical data. If not provided then the
            date is set to the ``asset.ListedEquity.get_last_dividend_date()``
            date for each asset in the ``asset_list`` argument.
        to_date : datetime.date, optional
            Inclusive end date of historical data. If not provide then the date
            is set to today.
        feed : str
            The data feed module to use:
                'EOD' - eod_historical_data

        Returns
        -------
        pandas.DataFrame
            A pandas DataFrame with the historical data for the specified
            securities and date ranges. The DataFrame has the following columns:
                'date_stamp', 'isin', 'numerator', 'denominator'. The 'isin'
                column is the ISIN code of the security and is key to identifying
                the security the time series belongs to.
            The DataFrame is empty if no data was found.

        """
        # Generate date list with date ranges for each asset.
        from_date_list, to_date_list = self.date_preprocessor(
            asset_list, from_date, to_date, series="split"
        )

        # Assemble symbol list
        symbol_list = list()
        for sec, from_date, to_date in zip(asset_list, from_date_list, to_date_list):
            symbol_list.append((sec.ticker, sec.exchange.eod_code, from_date, to_date))

        # Pick feed
        if feed == "EOD":
            feed = MultiHistorical()
            # Columns to keep and rename to a standard. This is also then a check
            # for expected columns.
            column_dict = {
                "date": "date_stamp",
                "ticker": "ticker",
                "exchange": "mic",
                "split": "split",
            }
            # Columns to treats as dates and convert to pandas datetime format.
            # This is also then a check for expected columns.
            date_columns_list = [
                "date_stamp",
            ]
            data = feed.get_splits(symbol_list)
            logger.debug("Got splits data.")
            # If no data then just return a simple empty pandas DataFrame.
            if data.empty:
                return pd.DataFrame([])
            #  Reset the index as we need to from here on treat the index as
            # column data. The security and date info is in the index
            data.reset_index(inplace=True)
            # Extract by columns name and rename to a standard. This is also
            # then a check for expected columns.
            data = data[list(column_dict.keys())]
            data.rename(columns=column_dict, inplace=True)
            # Replace EODHistoricalData.com's exchange codes (the mic column)
            # with exchange MICs
            eod_to_mic_dict = dict(
                [(s.exchange.eod_code, s.exchange.mic) for s in asset_list]
            )
            data.replace({"mic": eod_to_mic_dict}, inplace=True)
            # Augment the ticker-mic with the matching ISIN code using a mapping
            # dictionary
            mic_ticker_to_isin_dict = dict(
                [((s.exchange.mic, s.ticker), s.isin) for s in asset_list]
            )
            data["_key"] = data[["mic", "ticker"]].to_records(index=False).tolist()
            data["isin"] = data["_key"].map(mic_ticker_to_isin_dict)
            # These columns are expected by asset_base
            data.drop(columns=["_key", "mic", "ticker"], inplace=True)
            # Condition date
            for column in date_columns_list:
                data[column] = pd.to_datetime(data[column])
            # Extract split numerator and denominator from string
            # representation "n:d" to two integer columns then drop the
            # original string column
            split_columns = data["split"].str.split("/", expand=True)
            data["numerator"] = split_columns[0].astype(float)
            data["denominator"] = split_columns[1].astype(float)
            data.drop(columns=["split"], inplace=True)
        else:
            raise Exception("Feed {} not implemented.".format(feed))

        return data

    def get_forex_eod(self, forex_list, from_date=None, to_date=None, feed="EOD") -> pd.DataFrame:
        """Get historical EOD for a specified list of securities.

        This method fetches the data from the specified feed.

        forex_list : list of .asset_base.Forex instances
            A list of forex for which data are required.
        from_date : datetime.date, optional
            Inclusive start date of historical data. If not provided then the
            date is set to the ``asset.Forex.get_last_eod_date()`` date for each
            asset in the ``asset_list`` argument.
        to_date : datetime.date, optional
            Inclusive end date of historical data. If not provide then the date
            is set to today.
        feed : str
            The data feed module to use:
                'EOD' - eod_historical_data

        Returns
        -------
        pandas.DataFrame
            A pandas DataFrame with the historical data for the specified
            forex and date ranges. The DataFrame has the following columns:
                'date_stamp', 'ticker', 'adjusted_close', 'close', 'high', 'low',
                'open', 'volume'. The 'ticker' column is the forex ticker code
                and is key to identifying the forex the time series belongs to.
            The DataFrame is empty if no data was found.

        """
        # Generate date list with date ranges for each asset.
        from_date_list, to_date_list = self.date_preprocessor(
            forex_list, from_date, to_date, series="forex"
        )

        # Assemble symbol list
        symbol_list = list()
        for sec, from_date, to_date in zip(forex_list, from_date_list, to_date_list):
            symbol_list.append((sec.ticker, from_date, to_date))

        # Pick feed
        if feed == "EOD":
            feed = MultiHistorical()
            column_dict = {
                "date": "date_stamp",
                "ticker": "ticker",
                "adjusted_close": "adjusted_close",
                "close": "close",
                "high": "high",
                "low": "low",
                "open": "open",
                "volume": "volume",
            }
            data = feed.get_forex(symbol_list)
            logger.debug("Got Forex data.")
            # If no data then just return a simple empty pandas DataFrame.
            if data.empty:
                return pd.DataFrame([])
            #  Reset the index as we need to from here on treat the index as
            # column data. The security and date info is in the index
            data.reset_index(inplace=True)
            # Extract by columns name and rename to a standard. This is also
            # then a check for expected columns.
            data = data[list(column_dict.keys())]
            data.rename(columns=column_dict, inplace=True)
            # Condition date
            data["date_stamp"] = pd.to_datetime(data["date_stamp"])
        else:
            raise Exception("Feed {} not implemented.".format(feed))

        return data

    def get_indices_eod(self, index_list, from_date=None, to_date=None, feed="EOD") -> pd.DataFrame:
        """Get historical EOD for a specified list of indices.

        This method fetches the data from the specified feed.

        index_list : list of .asset_base.Index instances
            A list of forex for which data are required.
        from_date : datetime.date, optional
            Inclusive start date of historical data. If not provided then the
            date is set to the ``asset.Forex.get_last_eod_date()`` date for each
            asset in the ``asset_list`` argument.
        to_date : datetime.date, optional
            Inclusive end date of historical data. If not provide then the date
            is set to today.
        feed : str
            The data feed module to use:
                'EOD' - eod_historical_data

        Returns
        -------
        pandas.DataFrame
            A pandas DataFrame with the historical data for the specified
            indices and date ranges. The DataFrame has the following columns:
                'date_stamp', 'ticker', 'adjusted_close', 'close', 'high', 'low',
                'open', 'volume'. The 'ticker' column is the index ticker code
                and is key to identifying the index the time series belongs to.
            The DataFrame is empty if no data was found.

        """
        # Generate date list with date ranges for each asset.
        from_date_list, to_date_list = self.date_preprocessor(
            index_list, from_date, to_date, series="index"
        )

        # Assemble symbol list
        symbol_list = list()
        for sec, from_date, to_date in zip(index_list, from_date_list, to_date_list):
            symbol_list.append((sec.ticker, from_date, to_date))

        # Pick feed
        if feed == "EOD":
            feed = MultiHistorical()
            column_dict = {
                "date": "date_stamp",
                "ticker": "ticker",
                "adjusted_close": "adjusted_close",
                "close": "close",
                "high": "high",
                "low": "low",
                "open": "open",
                "volume": "volume",
            }
            data = feed.get_index(symbol_list)
            logger.debug("Got Forex data.")
            # If no data then just return a simple empty pandas DataFrame.
            if data.empty:
                return pd.DataFrame([])
            #  Reset the index as we need to from here on treat the index as
            # column data. The security and date info is in the index
            data.reset_index(inplace=True)
            # Extract by columns name and rename to a standard. This is also
            # then a check for expected columns.
            data = data[list(column_dict.keys())]
            data.rename(columns=column_dict, inplace=True)
            # Condition date
            data["date_stamp"] = pd.to_datetime(data["date_stamp"])
        else:
            raise Exception("Feed {} not implemented.".format(feed))

        return data
