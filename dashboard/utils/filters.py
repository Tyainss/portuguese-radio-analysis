import polars as pl
import streamlit as st
from streamlit_table_filter import table_filter


def filter_by_most_recent_min_date(df: pl.DataFrame, radio_col: str, date_col: str) -> pl.DataFrame:
    """
    Filters the dataframe to only include rows where the date is equal to the most recent
    minimum date among all radios.
    
    Parameters:
        df (pl.DataFrame): The input dataframe containing radio data.
        radio_col (str): The column name for radio identifiers.
        date_col (str): The column name for the date values.
    
    Returns:
        pl.DataFrame: Filtered dataframe.
    """
    # Compute the minimum date for each radio
    min_dates = df.group_by(radio_col).agg(pl.min(date_col).alias("min_date"))

    # Get the most recent minimum date across all radios
    most_recent_min_date = min_dates.select(pl.max("min_date")).item()

    # Filter the original dataframe to include only rows with the most recent minimum date
    return df.filter(pl.col(date_col) >= most_recent_min_date)

def filter_by_radio(
    df: pl.DataFrame,
    radio_name_col: str,
    radio_selected: str | list[str],
    exclude: bool = False
) -> pl.DataFrame:
    """
    Filter the dataframe based on the selected radio(s).

    Args:
        df: Polars DataFrame.
        radio_name_col: Column containing radio names.
        radio_selected: The radio(s) to filter (or exclude). Can be a single radio name or a list of radio names.
        exclude: If True, returns all rows **except** the selected radio(s).

    Returns:
        A filtered Polars DataFrame.
    """
    if isinstance(radio_selected, str):  # Single radio case
        return df.filter(pl.col(radio_name_col) != radio_selected) if exclude else df.filter(pl.col(radio_name_col) == radio_selected)
    elif isinstance(radio_selected, list):  # Multiple radios case
        return df.filter(~pl.col(radio_name_col).is_in(radio_selected)) if exclude else df.filter(pl.col(radio_name_col).is_in(radio_selected))
    else:
        raise ValueError("radio_selected must be a string or a list of strings.")


def filter_by_date(df: pl.DataFrame, date_col: str, start_date, end_date=None) -> pl.DataFrame:
    """
    Filters rows where `date_col` is within [start_date, end_date].
    If `end_date` is not provided, filters dates starting from `start_date`.
    """
    condition = pl.col(date_col) >= start_date
    if end_date:
        condition &= pl.col(date_col) <= end_date
    return df.filter(condition)

def filter_by_table(
    radio_df: pl.DataFrame,
    other_radios_df: pl.DataFrame,
    column: str,
    key: str,
    label: str,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Render a shared table filter and apply its selection to both dataframes."""
    options = (
        pl.concat([
            radio_df.select(pl.col(column).alias('value'), pl.lit(True).alias('main_radio')),
            other_radios_df.select(pl.col(column).alias('value'), pl.lit(False).alias('main_radio')),
        ])
        .group_by('value')
        .agg(pl.len().alias('plays'), pl.col('main_radio').any())
        .sort(['plays', 'value'], descending=[True, False])
        .with_columns(
            # Keep null IDs distinct from every actual string, including empty strings.
            (pl.lit('value:') + pl.col('value')).fill_null('missing').alias('option_id'),
            (
                pl.col('value').fill_null('(Missing)')
                + pl.when(pl.col('main_radio')).then(pl.lit(' •')).otherwise(pl.lit(''))
            ).alias('display_name'),
        )
    )

    selected_ids = table_filter(
        options,
        key=key,
        id_column='option_id',
        display_columns=['display_name'],
        column_config={
            'display_name': st.column_config.TextColumn(
                label, width=150, help='Ordered by number of plays (descending)'
            ),
        },
        selection_label='Selected?',
    )

    if len(selected_ids) == options.height:
        return radio_df, other_radios_df

    if not selected_ids:
        return radio_df.head(0), other_radios_df.head(0)

    selected_values = options.filter(pl.col('option_id').is_in(selected_ids))['value']
    condition = pl.col(column).is_in(selected_values.implode(), nulls_equal=True)
    return radio_df.filter(condition), other_radios_df.filter(condition)


def update_release_year_selection_in_session_state():
    slider_range = st.session_state['release_year_slider']
    st.session_state['release_year_range'] = slider_range

def filter_by_release_year_range(df: pl.DataFrame, date_col: str, start_year: int, end_year: int) -> pl.DataFrame:
    """
    Filters a dataframe based on a selected range of release years.
    
    If both the min and max years in the dataframe are included in the selected range, 
    it also includes rows where `date_col` is `None`.

    Parameters:
        df (pl.DataFrame): The input dataframe.
        date_col (str): The column containing release dates.
        start_year (int): The starting year for filtering.
        end_year (int): The ending year for filtering.

    Returns:
        pl.DataFrame: Filtered dataframe.
    """
    if df.is_empty():
        return df
    # Extract min and max available years in the dataframe (excluding None values)
    min_max_years = df.select([
        pl.col(date_col).drop_nulls().dt.year().min().alias("min_year"),
        pl.col(date_col).drop_nulls().dt.year().max().alias("max_year")
    ]).row(0)  # Extracts values as a tuple

    min_year, max_year = min_max_years

    # Create the filtering condition
    year_condition = (pl.col(date_col).dt.year() >= start_year) & (pl.col(date_col).dt.year() <= end_year)

    # If selected range covers full data range, include None values
    if start_year <= min_year and end_year >= max_year:
        return df.filter(year_condition | pl.col(date_col).is_null())

    return df.filter(year_condition)
