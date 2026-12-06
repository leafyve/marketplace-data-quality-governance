copy into raw_{dataset}
from @delivery_stage/{attempt}/typed/
files = ('{dataset}.csv')
file_format = (format_name = 'DELIVERY_CSV')
on_error = 'ABORT_STATEMENT';
