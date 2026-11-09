"""Read and publish a separate, private broker snapshot of open paper orders."""

import argparse
from pathlib import Path

from paperbot_us.data import utc_time
from paperbot_us.monitor import AccountReader, MonitorError, _publish
from paperbot_us.native_broker import _reference
from paperbot_us.native_orders import TERMINAL


ORDERS_URL = 'https://paper-api.alpaca.markets/v2/orders?status=open&limit=500&nested=false'


class PendingOrderReader(AccountReader):
    def read(self):
        try:
            headers = {'APCA-API-KEY-ID':self._key, 'APCA-API-SECRET-KEY':self._secret,
                       'Accept':'application/json'}
            payload = self._transport(ORDERS_URL, headers)
            received = utc_time(self._clock())
            if not isinstance(payload, list) or len(payload) >= 500:
                raise ValueError('complete order list required')
            refs = [_reference(row, received) for row in payload]
            if (len({row.broker_order_id for row in refs}) != len(refs)
                    or any(row.status in TERMINAL or row.filled_quantity >= row.quantity for row in refs)):
                raise ValueError('invalid open order list')
            active = sorted((row for row in refs if row.status != 'held'),
                            key=lambda row:row.updated_at, reverse=True)
            orders = [
                dict(symbol=row.symbol,side=row.side,kind=row.order_type,
                     quantity=row.quantity,filled_quantity=row.filled_quantity,status=row.status,
                     time_in_force=row.time_in_force,updated_at=row.updated_at.timestamp(),
                     limit_price_usd=float(row.limit_price_usd) if row.limit_price_usd is not None else None,
                     stop_price_usd=float(row.stop_price_usd) if row.stop_price_usd is not None else None)
                for row in active[:20]
            ]
            return dict(schema=1,mode='paper',source='alpaca_paper',status='ok',
                        observed_at=received.timestamp(),open_orders_count=len(active),open_orders=orders)
        except Exception:
            raise MonitorError('paper_open_orders_unavailable') from None


def publish_orders(path, reader):
    try:
        snapshot = reader.read()
    except MonitorError:
        snapshot = dict(schema=1,mode='paper',source='alpaca_paper',status='unavailable')
    _publish(Path(path),snapshot)
    return snapshot


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--publish',required=True)
    args = parser.parse_args()
    try:
        result = publish_orders(args.publish,PendingOrderReader.from_environment())
    except (OSError,ValueError,MonitorError):
        return 1
    return 0 if result['status'] == 'ok' else 1


if __name__ == '__main__':
    raise SystemExit(main())
