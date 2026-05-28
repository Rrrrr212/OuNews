package com.oushangfeng.ounews.base;

import android.support.annotation.CallSuper;

import com.fasterxml.jackson.databind.JsonMappingException;
import com.oushangfeng.ounews.app.App;
import com.oushangfeng.ounews.callback.RequestCallback;
import com.oushangfeng.ounews.utils.NetUtil;
import com.socks.library.KLog;

import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.concurrent.TimeUnit;

import retrofit2.adapter.rxjava.HttpException;
import rx.Observable;
import rx.Subscriber;
import rx.functions.Func1;

/**
 * Created by Administrator on 2016/8/24 0024.
 * 把回调各个方法统一处理，并且这里对返回错误做了统一处理
 */
public class BaseSubscriber<T> extends Subscriber<T> {

    private RequestCallback<T> mRequestCallback;

    public BaseSubscriber(RequestCallback<T> requestCallback) {
        mRequestCallback = requestCallback;
    }

    /**
     * 提供网络请求重试机制的 transformer
     * @param maxRetries 最大重试次数
     * @param retryDelayMillis 重试延迟（毫秒）
     */
    public static <T> Observable.Transformer<T, T> retryWhenError(final int maxRetries, final long retryDelayMillis) {
        return new Observable.Transformer<T, T>() {
            @Override
            public Observable<T> call(Observable<T> observable) {
                return observable.retryWhen(new Func1<Observable<? extends Throwable>, Observable<?>>() {
                    private int retryCount = 0;

                    @Override
                    public Observable<?> call(Observable<? extends Throwable> errorObservable) {
                        return errorObservable.flatMap(new Func1<Throwable, Observable<?>>() {
                            @Override
                            public Observable<?> call(Throwable throwable) {
                                // 判断是否是网络相关异常
                                if ((throwable instanceof UnknownHostException || throwable instanceof SocketTimeoutException ||
                                        (throwable instanceof HttpException && 
                                         (((HttpException) throwable).code() == 504 || 
                                          ((HttpException) throwable).code() >= 500))) 
                                        && retryCount < maxRetries) {
                                    retryCount++;
                                    KLog.w("网络请求失败，将在 " + retryDelayMillis + "ms 后进行第 " + retryCount + " 次重试");
                                    return Observable.timer(retryDelayMillis, TimeUnit.MILLISECONDS);
                                }
                                // 其他异常不重试
                                return Observable.error(throwable);
                            }
                        });
                    }
                });
            }
        };
    }

    @CallSuper
    @Override
    public void onStart() {
        super.onStart();
        if (mRequestCallback != null) {
            mRequestCallback.beforeRequest();
        }
    }

    @CallSuper
    @Override
    public void onCompleted() {
        if (mRequestCallback != null) {
            mRequestCallback.requestComplete();
        }
    }

    @CallSuper
    @Override
    public void onError(Throwable e) {
        if (mRequestCallback != null) {
            String errorMsg = null;
            if (e instanceof HttpException) {
                HttpException httpException = (HttpException) e;
                switch (httpException.code()) {
                    case 400:
                        errorMsg = "请求参数错误！";
                        break;
                    case 401:
                        errorMsg = "未授权访问！";
                        break;
                    case 403:
                        errorMsg = "没有权限访问此链接！";
                        break;
                    case 404:
                        errorMsg = "请求的资源不存在！";
                        break;
                    case 500:
                        errorMsg = "服务器内部错误！";
                        break;
                    case 502:
                        errorMsg = "网关错误！";
                        break;
                    case 503:
                        errorMsg = "服务暂不可用！";
                        break;
                    case 504:
                        if (!NetUtil.isConnected(App.getContext())) {
                            errorMsg = "请检查网络连接！";
                        } else {
                            errorMsg = "网络连接超时，请稍后重试！";
                        }
                        break;
                    default:
                        errorMsg = "网络请求失败: " + httpException.message() + " (" + httpException.code() + ")";
                        break;
                }
            } else if (e instanceof UnknownHostException) {
                if (!NetUtil.isConnected(App.getContext())) {
                    errorMsg = "请检查您的网络连接！";
                } else {
                    errorMsg = "无法连接到服务器，请检查网址是否正确！";
                }
            } else if (e instanceof SocketTimeoutException) {
                errorMsg = "网络连接超时，请检查网络后重试！";
            } else if (e instanceof JsonMappingException) {
                errorMsg = "数据解析错误！";
            } else {
                errorMsg = "发生未知错误：" + e.getMessage();
            }
            KLog.e(e.toString());
            mRequestCallback.requestError(errorMsg);
        }
    }

    @CallSuper
    @Override
    public void onNext(T t) {
        if (mRequestCallback != null) {
            mRequestCallback.requestSuccess(t);
        }
    }
}
