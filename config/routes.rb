Rails.application.routes.draw do
  root "rooms#index"
  resources :rooms, only: [ :index, :show ] do
    member do
      post :invite_bot
    end
  end

  get "up" => "rails/health#show", as: :rails_health_check
end
