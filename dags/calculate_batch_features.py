import numpy as np
import pandas as pd
from sqlalchemy import create_engine


def load_source_tables(postgres_uri):
    """
    Загружает исходные таблицы из PostgreSQL.
    """

    engine = create_engine(postgres_uri)

    df_customers = pd.read_sql(sql="customers", con=engine)
    df_sessions = pd.read_sql(sql="sessions", con=engine)
    df_events = pd.read_sql(sql="events", con=engine)
    df_orders = pd.read_sql(sql="orders", con=engine)

    return df_customers, df_sessions, df_events, df_orders


def calculate_features(df_customers, df_events, df_sessions, df_orders, run_date):
    """
    Рассчитывает batch-признаки для всех customer_id на заданную run_date.
    """

    df_customers = df_customers.copy()
    df_events = df_events.copy()
    df_sessions = df_sessions.copy()
    df_orders = df_orders.copy()

    # подготовка данных
    df_customers['signup_date'] = pd.to_datetime(df_customers['signup_date'])
    df_events['timestamp'] = pd.to_datetime(df_events['timestamp'])
    df_sessions['start_time'] = pd.to_datetime(df_sessions['start_time'])
    df_orders['order_time'] = pd.to_datetime(df_orders['order_time'])

    # удаляем повторы событий
    df_events = df_events.drop_duplicates(subset=['event_id'], keep='first').reset_index(drop=True)

    # оставляем только события с product_id
    df_events = df_events.dropna(subset=['product_id']).reset_index(drop=True)
    run_date = pd.to_datetime(run_date)

    # используем только данные до run_date
    events = df_events[df_events['timestamp'] < run_date].copy()
    sessions = df_sessions[df_sessions['start_time'] < run_date].copy()
    orders = df_orders[df_orders['order_time'] < run_date].copy()
    customers = df_customers[df_customers['signup_date'] < run_date].copy()

    # финансовые признаки считаем только по orders
    orders['total_usd'] = pd.to_numeric(orders['total_usd'], errors='coerce').fillna(0.0)
    orders['subtotal_usd'] = pd.to_numeric(orders['subtotal_usd'], errors='coerce').fillna(0.0)

    df = customers[['customer_id']].copy()
    df['run_date'] = run_date

    events = events.merge(
        sessions[['session_id', 'customer_id']],
        on='session_id',
        how='inner'
    )

    for days in [7, 30]:
        start_bound = run_date - pd.Timedelta(days=days)
        sub_events = events[events['timestamp'] >= start_bound]
        
        # Счетчики количества событий
        pvs = sub_events[sub_events['event_type'] == 'page_view'].groupby('customer_id').size()
        atcs = sub_events[sub_events['event_type'] == 'add_to_cart'].groupby('customer_id').size()
        purchs = sub_events[sub_events['event_type'] == 'purchase'].groupby('customer_id').size()
        
        df[f'cnt_page_view_{days}d'] = df['customer_id'].map(pvs).fillna(0).astype(int)
        df[f'cnt_add_to_cart_{days}d'] = df['customer_id'].map(atcs).fillna(0).astype(int)
        df[f'cnt_purchase_{days}d'] = df['customer_id'].map(purchs).fillna(0).astype(int)
        
        # Расчет конверсий (0.0 при делении на ноль)
        df[f'cr_pv_to_atc_{days}d'] = np.where(
            df[f'cnt_page_view_{days}d'] > 0,
            df[f'cnt_add_to_cart_{days}d'] / df[f'cnt_page_view_{days}d'],
            0.0
        )
        df[f'cr_atc_to_purchase_{days}d'] = np.where(
            df[f'cnt_add_to_cart_{days}d'] > 0,
            df[f'cnt_purchase_{days}d'] / df[f'cnt_add_to_cart_{days}d'],
            0.0
        )
        
        if days == 7:
            df.drop(columns=['cnt_purchase_7d'], inplace=True)

        # Число уникальных товаров (без строк с пустым product_id)
        unique_prods = sub_events.groupby('customer_id')['product_id'].nunique()
        df[f'cnt_unique_products_{days}d'] = df['customer_id'].map(unique_prods).fillna(0).astype(int)

        # Счетчик количества сессий
        sub_sessions = sessions[sessions['start_time'] >= start_bound]
        session_cnt = sub_sessions.groupby('customer_id')['session_id'].nunique()
        df[f'cnt_sessions_{days}d'] = df['customer_id'].map(session_cnt).fillna(0).astype(int)

    # СТАТИЧЕСКИЙ БЛОК: признаки строго за 30 дней
    start_bound_30 = run_date - pd.Timedelta(days=30)
    events_30d = events[events['timestamp'] >= start_bound_30]
    sessions_30d = sessions[sessions['start_time'] >= start_bound_30]

    # Средняя длина сессии за 30 дней
    sess_bounds = events_30d.groupby(['customer_id', 'session_id'])['timestamp'].agg(['min', 'max'])
    sess_bounds['duration'] = (sess_bounds['max'] - sess_bounds['min']).dt.total_seconds()

    all_sess_30d = sessions_30d[['customer_id', 'session_id']].drop_duplicates()
    all_sess_30d = all_sess_30d.merge(sess_bounds['duration'].reset_index(), on=['customer_id', 'session_id'], how='left')
    all_sess_30d['duration'] = all_sess_30d['duration'].fillna(0.0)

    avg_session_len = all_sess_30d.groupby('customer_id')['duration'].mean()
    df['avg_session_duration_sec_30d'] = df['customer_id'].map(avg_session_len).fillna(0.0)

    # Число дней с последней покупки
    last_purchase_date = orders.groupby('customer_id')['order_time'].max()
    df['last_purchase_time'] = df['customer_id'].map(last_purchase_date)

    df['days_since_last_purchase'] = np.where(
        df['last_purchase_time'].notna(),
        (run_date - df['last_purchase_time']).dt.total_seconds() / 86400.0,
        -1.0
    )
    df.drop(columns=['last_purchase_time'], inplace=True)

    # Финансовые признаки по таблице Orders за 30 дней
    orders_30d = orders[orders['order_time'] >= start_bound_30]

    financials = orders_30d.groupby('customer_id').agg(
        cnt_orders_30d=('order_id', 'count'),
        sum_total_usd_30d=('total_usd', 'sum'),
        avg_total_usd_30d=('total_usd', 'mean')
    )

    df = df.merge(financials, on='customer_id', how='left')

    df['cnt_orders_30d'] = df['cnt_orders_30d'].fillna(0).astype(int)
    df['sum_total_usd_30d'] = df['sum_total_usd_30d'].fillna(0.0)
    df['avg_total_usd_30d'] = df['avg_total_usd_30d'].fillna(0.0)

    return df


def save_features(features, output_path):
    """
    Сохраняет batch-признаки в csv.
    """

    output_path.parent.mkdir(parents=True, exist_ok=True)
    features.to_csv(output_path, index=False)