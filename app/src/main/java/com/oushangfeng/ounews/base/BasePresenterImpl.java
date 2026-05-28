package com.oushangfeng.ounews.base;

import android.support.annotation.CallSuper;

import com.oushangfeng.ounews.callback.RequestCallback;

import rx.Subscription;
import rx.subscriptions.CompositeSubscription;

/**
 * ClassName: BasePresenterBasePresenterImpl<p>
 * Author:oubowu<p>
 * Fuction: 代理的基类实现<p>
 * CreateDate:2016/2/14 1:45<p>
 * UpdateUser:<p>
 * UpdateDate:<p>
 */
public class BasePresenterImpl<T extends BaseView, V> implements BasePresenter, RequestCallback<V> {

    protected CompositeSubscription mCompositeSubscription;
    protected T mView;

    public BasePresenterImpl(T view) {
        mView = view;
        mCompositeSubscription = new CompositeSubscription();
    }

    @Override
    public void onResume() {
    }

    @Override
    public void onDestroy() {
        if (mCompositeSubscription != null && !mCompositeSubscription.isUnsubscribed()) {
            mCompositeSubscription.unsubscribe();
        }
        mView = null;
    }
    
    /**
     * 添加订阅到 CompositeSubscription
     */
    protected void addSubscription(Subscription subscription) {
        if (mCompositeSubscription != null && subscription != null) {
            mCompositeSubscription.add(subscription);
        }
    }


    @Override
    public void beforeRequest() {
        mView.showProgress();
    }

    @CallSuper
    @Override
    public void requestError(String msg) {
        mView.hideProgress();
    }

    @Override
    public void requestComplete() {
        mView.hideProgress();
    }

    @Override
    public void requestSuccess(V data) {

    }
}
