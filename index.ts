import {
  catchError,
  from,
  Observable,
  of,
  OperatorFunction,
  pipe,
  timer,
} from 'rxjs';
import {
  mergeMap,
  map,
  delay,
  finalize,
  scan,
  last,
  tap,
  retry,
  endWith,
  throttleTime,
} from 'rxjs/operators';

interface MigrateStatus {
  id: number;
  status: string;
}

interface BatchState {
  successCount: number;
  successedIds: number[];
  failedIds: number[];
  totalProcessed: number;
}

const migrateSingleUser = (id: number): Observable<MigrateStatus> => {
  return of(id).pipe(
    delay(500),
    map((val) => {
      if (Math.random() <= 0.2) {
        throw Error(`ユーザー${val}の移行失敗`);
      }
      return { id: val, status: 'success' };
    }),
    // 失敗した場合はリトライする
    retry(2),
    // リトライでも解決できない場合はエラーログを出力してエラーステータスを返す
    catchError((err) => {
      console.error(`ユーザー${id}でリトライしましたが、解決できませんでした`);
      return of({ id, status: 'error' });
    })
  );
};

// 集計ロジックの切り出し
const accumulateBatchResult = (
  acc: BatchState,
  curr: MigrateStatus
): BatchState => {
  acc.totalProcessed++;
  if (curr.status === 'error') {
    acc.failedIds.push(curr.id);
  } else {
    acc.successCount++;
    acc.successedIds.push(curr.id);
  }
  return acc;
};

const logProgress = (
  totalCount: number
): OperatorFunction<BatchState, BatchState> => {
  return pipe(
    throttleTime(1000, undefined, { leading: true, trailing: true }),
    tap((state: BatchState) => {
      const percent = (state.totalProcessed / totalCount) * 100;
      console.log(
        `進捗: ${percent}% (成功: ${state.successCount}, 失敗: ${state.failedIds.length})`
      );
    })
  );
};

const renderFinalReport = (r) => {
  console.log('成功数', r.successCount);
  console.log('成功したユーザー一覧', r.successedIds.join(','));
  console.log(
    '失敗数',
    r.failedIds.length,
    '失敗したユーザーはこちら',
    r.failedIds
  );
};

const initialBatchState = {
  successCount: 0,
  successedIds: [],
  failedIds: [],
  totalProcessed: 0,
};

// 100人のユーザーを想定
const users = [...Array(101).keys()].slice(1);

from(users)
  .pipe(
    // 10並列で処理する
    mergeMap((id) => migrateSingleUser(id), 10),
    // 結果の集計
    scan<MigrateStatus, BatchState>(accumulateBatchResult, initialBatchState),
    // ログ出力
    logProgress(users.length),
    // 最終結果のみを抽出
    last(),
    finalize(() => {
      console.log('全処理終了');
    })
  )
  .subscribe((result) => {
    renderFinalReport(result);
  });
